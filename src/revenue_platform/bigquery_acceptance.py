"""BigQuery parity, independent DuckDB oracle, Authorized View/RLS RBAC, telemetry, ownership, and teardown audit.

All SQL builders and verification evaluators are unit-testable offline with mocks.
Live execution is strictly gated through scripts/verify_bigquery.py.
"""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
import json
from pathlib import Path
from typing import Any

import duckdb

from revenue_platform.bigquery_controls import (
    BQ_FAILSAFE_DAYS,
    BQ_MAX_TIME_TRAVEL_HOURS,
    GCS_SOFT_DELETE_RETENTION_SECONDS,
    normalize_bigquery_row,
    validate_identifier,
    validate_project_id,
)
from revenue_platform.runtime import (
    assert_enterprise,
    assert_expected,
    load_local,
    local_snapshot,
    run_dbt,
)

REQUIRED_POSITIVE_PROBES = (
    "loader_gcs_upload_and_raw_load",
    "builder_raw_read_and_target_write",
    "regional_reader_authorized_view_north_only",
    "exec_reader_authorized_view_all_regions",
)

REQUIRED_NEGATIVE_PROBES = (
    "regional_reader_publish_direct_read",
    "exec_reader_publish_direct_read",
    "regional_reader_raw_read",
    "regional_reader_build_read",
    "regional_reader_publish_delete",
    "exec_reader_raw_read",
    "exec_reader_build_read",
    "exec_reader_publish_delete",
    "builder_raw_delete",
    "builder_gcs_staging_read",
    "loader_build_read",
    "loader_publish_read",
    "regional_reader_gcs_staging_read",
    "exec_reader_gcs_staging_read",
)

CAMPAIGN_PRINCIPAL_ROLES = ("loader", "builder", "regional_reader", "exec_reader")

LEGITIMATE_NON_QUERY_KINDS = frozenset(
    {
        "gcs_upload",
        "bq_load_job",
        "bq_rls_policy_ddl",
        "gcs_denied_probe",
        "bq_denied_probe_pre_job",
        "bq_denied_probe_job",
    }
)

RLS_POLICY_DDL_STATEMENTS = frozenset({"CREATE_ROW_ACCESS_POLICY", "DROP_ROW_ACCESS_POLICY"})

REQUIRED_PRUNING_PROBES = (
    "period_end_pipeline_snapshot",
    "single_account_opportunity_history",
    "seven_day_window_pipeline",
)

EXACT_MONETARY_REFERENCE_SOURCE = "duckdb_authoritative_cent_grain_exact_decimal"


def is_verified_rls_policy_ddl_row(row: dict[str, Any]) -> bool:
    """Strictly verify a metadata-only Row-Access Policy DDL telemetry row (never infers 0 from missing fields alone)."""
    return (
        str(row.get("job_type") or "").upper() == "QUERY"
        and str(row.get("statement_type") or "").upper() in RLS_POLICY_DDL_STATEMENTS
        and str(row.get("state") or "").upper() == "DONE"
        and row.get("error_reason") is None
        and row.get("total_bytes_processed") in (None, 0)
        and row.get("total_slot_ms") in (None, 0)
        and row.get("total_bytes_billed") in (None, 0)
    )


def is_verified_rls_redacted_reader_row(
    row: dict[str, Any],
    *,
    rls_redacted_job_ids: set[str] | frozenset[str] = frozenset(),
) -> bool:
    """Strictly verify a BigQuery RLS billing-redacted authorized reader query telemetry row."""
    jid = str(row.get("job_id") or "").strip()
    phase = str(row.get("label_phase") or "")
    return (
        bool(jid)
        and jid in rls_redacted_job_ids
        and str(row.get("job_type") or "").upper() == "QUERY"
        and str(row.get("statement_type") or "").upper() == "SELECT"
        and str(row.get("state") or "").upper() == "DONE"
        and row.get("error_reason") is None
        and phase.endswith("_rbac")
        and row.get("principal_role") in ("regional_reader", "exec_reader")
        and row.get("total_bytes_billed") is None
    )


def is_verified_denied_probe_row(
    row: dict[str, Any],
    *,
    denied_probe_job_ids: set[str] | frozenset[str] = frozenset(),
) -> bool:
    """Strictly verify a negative authorization probe job denied by BigQuery (accessDenied/notFound, 0 processed)."""
    jid = str(row.get("job_id") or "").strip()
    phase = str(row.get("label_phase") or "")
    return (
        bool(jid)
        and jid in denied_probe_job_ids
        and str(row.get("job_type") or "").upper() == "QUERY"
        and str(row.get("state") or "").upper() == "DONE"
        and str(row.get("error_reason") or "") in ("accessDenied", "notFound")
        and phase.endswith("_neg_auth")
        and row.get("total_bytes_processed") in (None, 0)
        and row.get("total_bytes_billed") in (None, 0)
    )


def _fqn(project: str, dataset: str, table: str) -> str:
    return f"`{validate_project_id(project)}.{validate_identifier(dataset)}.{validate_identifier(table)}`"


def multiset_difference_sql(project: str, left_dataset: str, right_dataset: str, model: str) -> str:
    """Duplicate-aware BigQuery multiset difference using GROUP BY ALL + EXCEPT DISTINCT."""
    left = _fqn(project, left_dataset, model)
    right = _fqn(project, right_dataset, model)
    return (
        "SELECT COUNT(*) AS diff_groups FROM ("
        f"SELECT *, COUNT(*) AS _rmp_multiplicity FROM {left} GROUP BY ALL "
        "EXCEPT DISTINCT "
        f"SELECT *, COUNT(*) AS _rmp_multiplicity FROM {right} GROUP BY ALL"
        ") AS row_difference"
    )


def build_opportunity_keys_checkpoint_sql(
    project: str,
    build_dataset: str,
    keys_table_name: str = "_rmp_opportunity_keys",
) -> str:
    """Snapshot exact 9-column stg_opportunities rows for complete symmetric diff on Arm A and Arm B (P0-03)."""
    target = _fqn(project, build_dataset, keys_table_name)
    stg = _fqn(project, build_dataset, "stg_opportunities")
    return (
        f"CREATE OR REPLACE TABLE {target} AS "
        "SELECT event_id, opportunity_id, account_id, created_date, effective_date, "
        f"stage, amount_cents, origin, ingest_seq FROM {stg}"
    )


def build_bigquery_scenario_checks(project: str, raw_dataset: str) -> dict[str, str]:
    """BigQuery GoogleSQL translations of src/revenue_platform/scenario_checks.py (10 checks + 4 key checks)."""

    def tbl(name: str) -> str:
        return _fqn(project, raw_dataset, name)

    checks = {
        "booking_event_totals": f"""
            WITH b AS (
                SELECT a.commercial_event_id, SUM(b.amount_cents) AS cents, COUNT(*) AS components
                FROM {tbl("booking_events")} b
                JOIN {tbl("booking_attributes")} a USING (booking_event_id)
                GROUP BY 1
            )
            SELECT COUNT(*) FROM {tbl("commercial_events")} e
            LEFT JOIN b USING (commercial_event_id)
            WHERE b.cents IS NULL OR b.cents <> e.amount_cents OR b.components <> 12
        """,
        "booking_lineage": f"""
            SELECT COUNT(*) FROM {tbl("booking_events")} b
            LEFT JOIN {tbl("booking_attributes")} a USING (booking_event_id)
            LEFT JOIN {tbl("commercial_events")} e USING (commercial_event_id)
            WHERE e.commercial_event_id IS NULL OR b.contract_id <> e.contract_id
               OR b.event_type <> e.event_type OR b.event_date <> e.event_date
        """,
        "won_commercial_authority": f"""
            SELECT COUNT(*) FROM {tbl("commercial_events")} e
            JOIN {tbl("subscription_contracts")} c USING (contract_id)
            WHERE NOT EXISTS (
                SELECT 1 FROM {tbl("opportunity_events")} o
                WHERE o.opportunity_id = e.opportunity_id AND o.account_id = c.account_id
                  AND o.stage = 'won' AND o.effective_date <= e.event_date
            ) OR EXISTS (
                SELECT 1 FROM {tbl("opportunity_events")} o
                WHERE o.opportunity_id = e.opportunity_id AND o.stage = 'lost'
            )
        """,
        "quarterly_event_dates": f"""
            SELECT COUNT(*) FROM {tbl("commercial_events")}
            WHERE event_date < DATE '2026-01-01' OR event_date > DATE '2026-03-31'
               OR event_date < term_start OR event_date >= term_end
        """,
        "commitment_economics": f"""
            SELECT COUNT(*) FROM {tbl("commercial_events")}
            WHERE amount_cents <> CASE
                WHEN event_type IN ('new_business', 'renewal') THEN new_monthly_cents * 12
                ELSE CAST(FLOOR(
                    CAST(new_monthly_cents - prior_monthly_cents AS BIGNUMERIC) * 12
                    * DATE_DIFF(term_end, event_date, DAY)
                    / DATE_DIFF(term_end, term_start, DAY)
                ) AS INT64)
            END
        """,
        "booked_fee_matches_contract": f"""
            SELECT COUNT(*) FROM {tbl("commercial_events")} e
            LEFT JOIN {tbl("subscription_contracts")} c USING (contract_id)
            WHERE c.contract_id IS NULL OR (
                CASE WHEN e.event_type = 'cancellation' THEN e.prior_monthly_cents
                     ELSE e.new_monthly_cents END
            ) * c.billing_months <> c.fee_cents
        """,
        "invoice_fee_and_service_dates": f"""
            WITH i AS (
                SELECT invoice_id, contract_id, MIN(event_date) AS issued_on, SUM(amount_cents) AS cents
                FROM {tbl("invoice_lines")} WHERE line_type = 'charge' GROUP BY 1, 2
            )
            SELECT COUNT(*) FROM i
            LEFT JOIN {tbl("subscription_contracts")} c USING (contract_id)
            WHERE c.contract_id IS NULL OR i.cents <> c.fee_cents
               OR i.issued_on < c.start_date OR i.issued_on >= c.end_date
        """,
        "descriptor_references": f"""
            SELECT COUNT(*) FROM {tbl("contract_attributes")} a
            LEFT JOIN {tbl("subscription_contracts")} c USING (contract_id)
            WHERE c.contract_id IS NULL OR NOT EXISTS (
                SELECT 1 FROM {tbl("opportunity_events")} o
                WHERE o.opportunity_id = a.opportunity_id
                  AND o.account_id = c.account_id AND o.stage = 'won'
            )
        """,
        "installed_wins_outside_current_cohort": f"""
            SELECT COUNT(*) FROM {tbl("opportunity_events")}
            WHERE origin IN ('acquisition_history', 'renewal') AND created_date >= DATE '2026-01-01'
        """,
        "fee_segments_do_not_overlap": f"""
            SELECT COUNT(*) FROM {tbl("subscription_contracts")} a
            JOIN {tbl("contract_attributes")} aa ON a.contract_id = aa.contract_id
            JOIN {tbl("contract_attributes")} bb ON aa.opportunity_id = bb.opportunity_id
            JOIN {tbl("subscription_contracts")} b ON b.contract_id = bb.contract_id
            WHERE a.contract_id < b.contract_id
              AND a.start_date < b.end_date AND b.start_date < a.end_date
        """,
    }
    for table, key in (
        ("account_attributes", "account_id"),
        ("contract_attributes", "contract_id"),
        ("commercial_events", "commercial_event_id"),
        ("booking_attributes", "booking_event_id"),
    ):
        checks[f"{table}_keys"] = f"SELECT COUNT(*) - COUNT(DISTINCT {key}) FROM {tbl(table)}"
    return {name: " ".join(sql.split()) for name, sql in checks.items()}


def build_consumer_publication_statements(
    project: str,
    opt_dataset: str,
    publish_dataset: str,
    *,
    regional_sa: str,
    exec_sa: str,
    regional_value: str = "North",
) -> dict[str, str]:
    """DML-only promotion into internal *_publish table + Row-Access Policies."""
    src_metrics = _fqn(project, opt_dataset, "mart_metric_values")
    pub_table = _fqn(project, publish_dataset, "published_metric_values")
    safe_region = regional_value.replace("'", "")
    return {
        "truncate_published": f"TRUNCATE TABLE {pub_table}",
        "insert_published": (
            f"INSERT INTO {pub_table} "
            "(region, metric_id, value, numerator, denominator, excluded, unit, definition_version, period_start, period_end) "
            "SELECT region, metric_id, value, numerator, denominator, excluded, unit, definition_version, period_start, period_end "
            f"FROM {src_metrics}"
        ),
        "drop_old_rls": f"DROP ALL ROW ACCESS POLICIES ON {pub_table}",
        "rls_regional_reader": (
            f"CREATE ROW ACCESS POLICY rls_regional_only ON {pub_table} "
            f"GRANT TO ('serviceAccount:{regional_sa}') "
            f"FILTER USING (region = '{safe_region}')"
        ),
        "rls_exec_reader": (
            f"CREATE ROW ACCESS POLICY rls_exec_all ON {pub_table} "
            f"GRANT TO ('serviceAccount:{exec_sa}') "
            "FILTER USING (TRUE)"
        ),
    }


def build_pruning_probes(project: str, dataset: str, sample_account_id: str) -> dict[str, str]:
    """Uncached analytical read probes comparing unpartitioned Arm A vs partitioned/clustered Arm B."""
    fct = _fqn(project, dataset, "fct_opportunity_daily")
    pipe = _fqn(project, dataset, "mart_pipeline")
    safe_acct = sample_account_id.replace("'", "")
    return {
        "period_end_pipeline_snapshot": (
            f"SELECT region, SUM(pipeline_cents) AS total_pipeline_cents "
            f"FROM {pipe} WHERE date_day = DATE '2026-03-31' GROUP BY region ORDER BY region"
        ),
        "single_account_opportunity_history": (
            f"SELECT date_day, stage, SUM(amount_cents) AS amount_cents "
            f"FROM {fct} WHERE account_id = '{safe_acct}' GROUP BY date_day, stage ORDER BY date_day, stage"
        ),
        "seven_day_window_pipeline": (
            f"SELECT date_day, region, SUM(pipeline_cents) AS total_pipeline_cents "
            f"FROM {pipe} WHERE date_day BETWEEN DATE '2026-03-25' AND DATE '2026-03-31' "
            "GROUP BY date_day, region ORDER BY date_day, region"
        ),
    }


def build_jobs_by_user_telemetry_sql(region: str, run_id: str, *, phase: str | None = None) -> str:
    """Narrowly scoped telemetry query using INFORMATION_SCHEMA.JOBS_BY_USER (requires own bigquery.jobs.list)."""
    safe_region = region.lower()
    phase_filter = (
        f" AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'phase' AND l.value = '{phase}')"
        if phase
        else ""
    )
    return (
        "SELECT job_id, job_type, statement_type, state, error_result.reason AS error_reason, "
        "(SELECT l.value FROM UNNEST(labels) l WHERE l.key = 'run_id' LIMIT 1) AS label_run_id, "
        "(SELECT l.value FROM UNNEST(labels) l WHERE l.key = 'phase' LIMIT 1) AS label_phase, "
        "total_bytes_processed, total_bytes_billed, total_slot_ms, cache_hit, "
        "creation_time, start_time, end_time, "
        "(SELECT COALESCE(SUM(shuffle_output_bytes), 0) FROM UNNEST(job_stages)) AS shuffle_output_bytes, "
        "(SELECT COALESCE(SUM(shuffle_output_bytes_spilled), 0) FROM UNNEST(job_stages)) AS shuffle_output_bytes_spilled "
        f"FROM `region-{safe_region}`.INFORMATION_SCHEMA.JOBS_BY_USER "
        "WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY) "
        f"AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'run_id' AND l.value = '{run_id}')"
        f"{phase_filter} "
        "ORDER BY creation_time"
    )


def extract_dbt_run_results_summary(target_dir: Path) -> dict[str, Any]:
    """Parse dbt run_results.json; require 15 models + 30 tests passed AND a non-empty BigQuery job_id on every node."""
    rr_path = Path(target_dir) / "run_results.json"
    if not rr_path.exists():
        raise FileNotFoundError(f"Missing dbt run_results.json in {target_dir}")
    data = json.loads(rr_path.read_text(encoding="utf-8"))
    results = data.get("results", [])
    model_nodes = [r for r in results if str(r.get("unique_id", "")).startswith("model.")]
    test_nodes = [r for r in results if str(r.get("unique_id", "")).startswith("test.")]
    non_passing = [
        {"unique_id": r.get("unique_id"), "status": r.get("status")}
        for r in results
        if r.get("status") not in ("success", "pass")
    ]
    if len(model_nodes) != 15 or len(test_nodes) != 30 or non_passing:
        raise AssertionError(
            f"Incomplete or failing dbt build in {target_dir}: "
            f"models={len(model_nodes)}, tests={len(test_nodes)}, non_passing={non_passing}"
        )

    node_job_bindings: list[dict[str, Any]] = []
    missing_job_nodes: list[str] = []
    job_ids: list[str] = []
    for node in (*model_nodes, *test_nodes):
        uid = str(node.get("unique_id", ""))
        resp = node.get("adapter_response")
        jid = str(resp.get("job_id") or "").strip() if isinstance(resp, dict) else ""
        if not jid:
            missing_job_nodes.append(uid)
            continue
        job_ids.append(jid)
        node_job_bindings.append(
            {
                "unique_id": uid,
                "resource_type": "model" if uid.startswith("model.") else "test",
                "status": str(node.get("status")),
                "job_id": jid,
            }
        )
    if missing_job_nodes:
        raise AssertionError(
            f"Missing BigQuery job_id on {len(missing_job_nodes)} dbt node(s) in {target_dir}: "
            f"{missing_job_nodes[:10]}"
        )
    return {
        "execution_outcome": "passed",
        "models_passed": len(model_nodes),
        "tests_passed": len(test_nodes),
        "dbt_job_ids": sorted(set(job_ids)),
        "node_job_bindings": node_job_bindings,
        "elapsed_seconds": data.get("elapsed_time"),
    }


def reconcile_provider_telemetry(
    telemetry_rows: list[dict[str, Any]],
    recorded_job_ids: list[str] | set[str],
    *,
    expected_run_id: str | None = None,
    rls_redacted_job_ids: set[str] | list[str] | None = None,
    denied_probe_job_ids: set[str] | list[str] | None = None,
) -> dict[str, Any]:
    """Fail closed on empty telemetry, duplicate/missing job IDs, missing labels, or unexplained missing billing.

    Explicitly distinguishes:
    - Confirmed billed QUERY jobs (`total_bytes_billed >= 0`)
    - Legitimate non-query BigQuery LOAD jobs (`job_type == "LOAD"`)
    - Verified metadata-only Row-Access Policy DDL (`CREATE/DROP_ROW_ACCESS_POLICY`, 0 bytes processed/slot_ms)
    - Verified RLS billing-redacted authorized reader queries (backed by full conservative ledger reservation)
    - Verified denied negative-authorization probe jobs (`accessDenied`/`notFound`, 0 bytes processed)
    """
    if not telemetry_rows:
        raise AssertionError(
            "Provider telemetry is empty; cannot validate cloud execution or spend"
        )
    normalized = [normalize_bigquery_row(r) for r in telemetry_rows]
    rls_set = {str(j) for j in (rls_redacted_job_ids or ()) if str(j).strip()}
    denied_set = {str(j) for j in (denied_probe_job_ids or ()) if str(j).strip()}

    observed_ids: set[str] = set()
    query_job_count = 0
    non_query_load_job_count = 0
    metadata_ddl_job_count = 0
    rls_redacted_reader_job_count = 0
    denied_probe_job_count = 0
    observed_rls_redacted: list[str] = []

    for row in normalized:
        jid = str(row.get("job_id") or "").strip()
        if not jid:
            raise AssertionError("Telemetry row missing job_id")
        if jid in observed_ids:
            raise AssertionError(f"Duplicate telemetry row for job_id {jid}")
        observed_ids.add(jid)
        if expected_run_id is not None:
            if row.get("label_run_id") != expected_run_id:
                raise AssertionError(
                    f"Telemetry job {jid} run_id label {row.get('label_run_id')!r} != expected {expected_run_id!r}"
                )
            if not str(row.get("label_phase") or "").strip():
                raise AssertionError(f"Telemetry job {jid} missing required label_phase")
        jtype = str(row.get("job_type") or "").upper()
        if jtype == "LOAD":
            non_query_load_job_count += 1
        elif jtype == "QUERY":
            if is_verified_rls_policy_ddl_row(row):
                metadata_ddl_job_count += 1
            elif is_verified_rls_redacted_reader_row(row, rls_redacted_job_ids=rls_set):
                rls_redacted_reader_job_count += 1
                observed_rls_redacted.append(jid)
            elif is_verified_denied_probe_row(row, denied_probe_job_ids=denied_set):
                denied_probe_job_count += 1
            else:
                query_job_count += 1
                if row.get("total_bytes_billed") is None or int(row["total_bytes_billed"]) < 0:
                    raise AssertionError(
                        f"Incomplete provider billing metadata: total_bytes_billed is invalid for {jid}"
                    )
        else:
            raise AssertionError(
                f"Unrecognized or missing job_type {row.get('job_type')!r} for telemetry job {jid}"
            )
    missing_ids = sorted(set(str(j) for j in recorded_job_ids) - observed_ids)
    if missing_ids:
        raise AssertionError(
            f"Provider JOBS_BY_USER telemetry missing {len(missing_ids)} submitted job IDs: {missing_ids[:10]}"
        )
    missing_rls = sorted(rls_set - set(observed_rls_redacted))
    if missing_rls:
        raise AssertionError(
            f"RLS-redacted reader job IDs failed provider telemetry verification: {missing_rls}"
        )
    total_billed = sum(int(r.get("total_bytes_billed") or 0) for r in normalized)
    total_processed = sum(int(r.get("total_bytes_processed") or 0) for r in normalized)
    total_slot_ms = sum(int(r.get("total_slot_ms") or 0) for r in normalized)
    total_spilled = sum(int(r.get("shuffle_output_bytes_spilled") or 0) for r in normalized)
    return {
        "telemetry_job_count": len(normalized),
        "query_job_count": query_job_count,
        "metadata_ddl_job_count": metadata_ddl_job_count,
        "rls_redacted_reader_job_count": rls_redacted_reader_job_count,
        "rls_redacted_reader_job_ids": sorted(observed_rls_redacted),
        "denied_probe_job_count": denied_probe_job_count,
        "non_query_load_job_count": non_query_load_job_count,
        "recorded_job_count": len(set(recorded_job_ids)),
        "all_recorded_jobs_observed": True,
        "total_bytes_processed": total_processed,
        "confirmed_bytes_billed": total_billed,
        "total_bytes_billed": total_billed,
        "total_slot_ms": total_slot_ms,
        "total_shuffle_bytes_spilled": total_spilled,
    }


def verify_resource_ownership(
    resource_kind: str,
    resource_name: str,
    *,
    observed_labels: dict[str, str] | None,
    observed_location: str | None,
    expected_labels: dict[str, str],
    expected_location: str,
) -> dict[str, Any]:
    """Fail closed before any destructive GCS/BigQuery operation if labels or location do not match (P0-06)."""
    obs = dict(observed_labels or {})
    mismatched = {
        k: {"expected": v, "observed": obs.get(k)}
        for k, v in expected_labels.items()
        if obs.get(k) != v
    }
    if mismatched:
        raise PermissionError(
            f"Refusing destructive action on {resource_kind} {resource_name!r}: ownership label mismatch {mismatched}"
        )
    if (observed_location or "").lower() != expected_location.lower():
        raise PermissionError(
            f"Refusing destructive action on {resource_kind} {resource_name!r}: "
            f"location {observed_location!r} != expected {expected_location!r}"
        )
    return {
        "resource_kind": resource_kind,
        "resource_name": resource_name,
        "ownership_verified": True,
    }


def reconcile_monetary_cent_reference(
    exact_cents: Decimal | int | None,
    duckdb_published_value: Decimal | str | int | None,
    *,
    duckdb_division_type: str | None,
    duckdb_conn: Any | None = None,
) -> tuple[Decimal | None, dict[str, Any] | None]:
    """Derive exact USD reference from DuckDB cent-grain totals and verify published DOUBLE drift deterministically.

    - Never introduces a generic floating-point epsilon tolerance.
    - Rejects lossy Python floats and unexplained discrepancies (even 1e-8).
    - Accepts a discrepancy in untouched DuckDB's published mart_metric_values ONLY when
      DuckDB's division type is confirmed DOUBLE and the published value equals DuckDB's exact
      deterministic `CAST(CAST(exact_cents AS DOUBLE) / 100.0 AS DECIMAL(18,8))` output.
    """
    if isinstance(exact_cents, float) or isinstance(duckdb_published_value, float):
        raise TypeError("Refusing lossy float in exact-cent monetary oracle reconciliation")
    if exact_cents is None:
        if duckdb_published_value is not None:
            raise AssertionError(
                f"NULL cent-grain reference disagrees with non-NULL published value {duckdb_published_value!r}"
            )
        return None, None
    if duckdb_published_value is None:
        raise AssertionError(
            f"Non-NULL cent-grain reference {exact_cents!r} disagrees with NULL published value"
        )

    cents_dec = Decimal(str(exact_cents))
    exact_usd = cents_dec / Decimal("100")
    pub_dec = Decimal(str(duckdb_published_value))
    if pub_dec == exact_usd:
        return exact_usd, None

    div_type = str(duckdb_division_type or "").upper()
    if div_type != "DOUBLE":
        raise AssertionError(
            f"Unexplained DuckDB monetary discrepancy without DOUBLE promotion: "
            f"exact_cents={cents_dec}, exact_usd={exact_usd}, published={pub_dec}, div_type={div_type!r}"
        )

    own_conn = duckdb_conn is None
    conn = duckdb.connect(":memory:") if own_conn else duckdb_conn
    try:
        deterministic_double_raw = conn.execute(
            "SELECT CAST(CAST(? AS DOUBLE) / 100.0 AS DECIMAL(18,8))", [cents_dec]
        ).fetchone()[0]
    finally:
        if own_conn:
            conn.close()
    deterministic_double = Decimal(str(deterministic_double_raw))
    if pub_dec != deterministic_double:
        raise AssertionError(
            f"DuckDB published monetary value {pub_dec} does not match exact value {exact_usd} "
            f"or deterministic DOUBLE cast {deterministic_double} for exact_cents={cents_dec}"
        )
    discrepancy = {
        "exact_cents": format(cents_dec, "f"),
        "exact_monetary_value": format(exact_usd, "f"),
        "duckdb_published_value": format(pub_dec, "f"),
        "duckdb_deterministic_double_cast": format(deterministic_double, "f"),
        "delta_published_minus_exact": format(pub_dec - exact_usd, "f"),
        "duckdb_division_type": "DOUBLE",
        "matches_deterministic_double_conversion": True,
    }
    return exact_usd, discrepancy


def derive_exact_cent_duckdb_oracle_metrics(
    db_path_or_conn: Path | str | Any,
    published_metrics: list[dict[str, Any]],
    *,
    period_start: str = "2026-01-01",
    period_end: str = "2026-03-31",
    arr_policy: str = "1.0",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Derive exact Decimal monetary & 8-decimal ratio references directly from DuckDB cent/count tables.

    Preserves untouched dbt/ SQL unchanged while proving deterministically whether any discrepancy in
    DuckDB's mart_metric_values arises exclusively from DuckDB's existing DOUBLE division conversion.
    """
    own_conn = isinstance(db_path_or_conn, (str, Path))
    conn = duckdb.connect(str(db_path_or_conn), read_only=True) if own_conn else db_path_or_conn
    try:
        rows = conn.execute(
            """
            WITH regions AS (
                SELECT DISTINCT region FROM analytics.dim_account
            ),
            p AS (
                SELECT region, SUM(pipeline_cents) AS amount
                FROM analytics.mart_pipeline
                WHERE date_day = CAST(? AS DATE)
                GROUP BY region
            ),
            f AS (
                SELECT region,
                       SUM(bookings_cents) AS b,
                       SUM(invoiced_cents) AS i,
                       SUM(cash_cents) AS c
                FROM analytics.mart_flows
                WHERE event_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
                GROUP BY region
            ),
            a AS (
                SELECT region, SUM(arr_cents) AS amount
                FROM analytics.mart_arr
                WHERE date_day = CAST(? AS DATE)
                GROUP BY region
            ),
            w AS (
                SELECT region,
                       SUM(wins) AS wins,
                       SUM(mature_opportunities) AS mature,
                       SUM(opportunities - mature_opportunities) AS excluded
                FROM analytics.mart_cohorts
                WHERE cohort_month BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
                GROUP BY region
            ),
            by_region AS (
                SELECT r.region,
                       COALESCE(p.amount, 0) AS pipeline,
                       COALESCE(f.b, 0) AS bookings,
                       COALESCE(f.i, 0) AS invoiced,
                       COALESCE(f.c, 0) AS cash,
                       COALESCE(a.amount, 0) AS arr,
                       COALESCE(w.wins, 0) AS wins,
                       COALESCE(w.mature, 0) AS mature,
                       COALESCE(w.excluded, 0) AS excluded
                FROM regions r
                LEFT JOIN p ON r.region = p.region
                LEFT JOIN f ON r.region = f.region
                LEFT JOIN a ON r.region = a.region
                LEFT JOIN w ON r.region = w.region
            ),
            combined AS (
                SELECT * FROM by_region
                UNION ALL
                SELECT 'ALL',
                       SUM(pipeline), SUM(bookings), SUM(invoiced), SUM(cash), SUM(arr),
                       SUM(wins), SUM(mature), SUM(excluded)
                FROM by_region
            )
            SELECT region,
                   pipeline, typeof(pipeline / 100.0) AS t_pipeline,
                   bookings, typeof(bookings / 100.0) AS t_bookings,
                   invoiced, typeof(invoiced / 100.0) AS t_invoiced,
                   cash, typeof(cash / 100.0) AS t_cash,
                   arr, typeof(arr / 100.0) AS t_arr,
                   wins, mature, excluded
            FROM combined
            ORDER BY region
            """,
            [period_end, period_start, period_end, period_end, period_start, period_end],
        ).fetchall()

        published_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for raw_pub in published_metrics:
            norm_pub = normalize_bigquery_row(raw_pub)
            key = (str(norm_pub["metric_id"]), str(norm_pub["region"]))
            if key in published_by_key:
                raise AssertionError(f"Duplicate published oracle metric grain: {key}")
            published_by_key[key] = norm_pub

        exact_metrics: list[dict[str, Any]] = []
        double_discrepancies: list[dict[str, Any]] = []
        seen_keys: set[tuple[str, str]] = set()

        for (
            region,
            pipeline,
            t_pipeline,
            bookings,
            t_bookings,
            invoiced,
            t_invoiced,
            cash,
            t_cash,
            arr,
            t_arr,
            wins,
            mature,
            excluded,
        ) in rows:
            reg = str(region)
            monetary_specs = (
                ("open_pipeline", pipeline, t_pipeline, "1.0"),
                ("net_bookings", bookings, t_bookings, "1.0"),
                ("net_invoiced", invoiced, t_invoiced, "1.0"),
                ("cash_received", cash, t_cash, "1.0"),
                ("period_end_arr", arr, t_arr, arr_policy),
            )
            for metric_id, raw_cents, div_type, def_ver in monetary_specs:
                key = (metric_id, reg)
                if key not in published_by_key:
                    raise AssertionError(
                        f"Cent-grain metric {key} missing from DuckDB mart_metric_values"
                    )
                seen_keys.add(key)
                pub = published_by_key[key]
                pub_val = None if pub["value"] is None else Decimal(str(pub["value"]))
                exact_usd, disc = reconcile_monetary_cent_reference(
                    raw_cents,
                    pub_val,
                    duckdb_division_type=div_type,
                    duckdb_conn=conn,
                )
                if disc is not None:
                    double_discrepancies.append({"metric_id": metric_id, "region": reg, **disc})
                if (
                    pub.get("numerator") is not None
                    or pub.get("denominator") is not None
                    or int(pub["excluded"]) != 0
                    or str(pub["unit"]) != "USD"
                    or str(pub["definition_version"]) != def_ver
                    or str(pub.get("period_start", "")) != period_start
                    or str(pub.get("period_end", "")) != period_end
                ):
                    raise AssertionError(f"Published USD metric metadata mismatch on {key}: {pub}")
                exact_metrics.append(
                    normalize_bigquery_row(
                        {
                            "region": reg,
                            "metric_id": metric_id,
                            "value": exact_usd,
                            "numerator": None,
                            "denominator": None,
                            "excluded": 0,
                            "unit": "USD",
                            "definition_version": def_ver,
                            "period_start": period_start,
                            "period_end": period_end,
                        }
                    )
                )

            ratio_key = ("cohort_win_rate", reg)
            if ratio_key not in published_by_key:
                raise AssertionError(
                    f"Cohort metric {ratio_key} missing from DuckDB mart_metric_values"
                )
            seen_keys.add(ratio_key)
            pub_r = published_by_key[ratio_key]
            wins_int = int(wins)
            mature_int = int(mature)
            excl_int = int(excluded)
            exact_ratio = (
                None
                if mature_int == 0
                else (Decimal(wins_int) / Decimal(mature_int)).quantize(
                    Decimal("0.00000001"), rounding=ROUND_HALF_UP
                )
            )
            pub_ratio = None if pub_r["value"] is None else Decimal(str(pub_r["value"]))
            if pub_ratio != exact_ratio:
                raise AssertionError(
                    f"Strict 8-decimal cohort_win_rate mismatch on {ratio_key}: "
                    f"exact={exact_ratio}, duckdb_published={pub_ratio}"
                )
            if (
                Decimal(str(pub_r["numerator"])) != Decimal(wins_int)
                or Decimal(str(pub_r["denominator"])) != Decimal(mature_int)
                or int(pub_r["excluded"]) != excl_int
                or str(pub_r["unit"]) != "ratio"
                or str(pub_r["definition_version"]) != "1.0"
                or str(pub_r.get("period_start", "")) != period_start
                or str(pub_r.get("period_end", "")) != period_end
            ):
                raise AssertionError(
                    f"Published cohort_win_rate metadata mismatch on {ratio_key}: {pub_r}"
                )
            exact_metrics.append(
                normalize_bigquery_row(
                    {
                        "region": reg,
                        "metric_id": "cohort_win_rate",
                        "value": exact_ratio,
                        "numerator": Decimal(wins_int).quantize(Decimal("0.00")),
                        "denominator": Decimal(mature_int).quantize(Decimal("0.00")),
                        "excluded": excl_int,
                        "unit": "ratio",
                        "definition_version": "1.0",
                        "period_start": period_start,
                        "period_end": period_end,
                    }
                )
            )

        extra_keys = sorted(set(published_by_key) - seen_keys)
        if extra_keys:
            raise AssertionError(f"Unexpected extra DuckDB mart_metric_values grains: {extra_keys}")

        exact_metrics.sort(key=lambda r: (str(r["metric_id"]), str(r["region"])))
        double_discrepancies.sort(key=lambda r: (str(r["metric_id"]), str(r["region"])))
        return exact_metrics, double_discrepancies
    finally:
        if own_conn:
            conn.close()


def compute_independent_duckdb_oracle(
    profile: str,
    source_dir: Path,
    workspace: Path,
) -> dict[str, Any]:
    """Execute the untouched DuckDB dbt/ project on identical source CSVs as an independent oracle."""
    oracle_ws = Path(workspace) / f"independent-duckdb-oracle-{profile}"
    db_path = oracle_ws / "oracle.duckdb"
    load_local(db_path, late=True, source_dir=source_dir)
    run_dbt(db_path, oracle_ws / "dbt", full_refresh=True, policy="1.0", target="local")
    snapshot = local_snapshot(db_path)
    if profile == "fixture":
        assert_expected(snapshot, policy="1.0")
    else:
        assert_enterprise(snapshot, policy="1.0")
    exact_metrics, double_discrepancies = derive_exact_cent_duckdb_oracle_metrics(
        db_path, snapshot["metrics"]
    )
    return {
        "oracle_engine": "duckdb_untouched_dbt",
        "monetary_reference_source": EXACT_MONETARY_REFERENCE_SOURCE,
        "profile": profile,
        "metrics": exact_metrics,
        "duckdb_published_double_conversion_discrepancies": double_discrepancies,
        "cohorts": [normalize_bigquery_row(r) for r in snapshot["cohorts"]],
        "bridge_count": len(snapshot["bridge"]),
    }


def _scalar(run_query, sql: str) -> Any:
    rows = run_query(sql)
    return rows[0][0]


def compare_model_multisets(
    run_query,
    project: str,
    left_dataset: str,
    right_dataset: str,
    models: list[str] | tuple[str, ...],
) -> list[dict[str, Any]]:
    """Verify exact BigQuery column contracts, row counts, and bidirectional multiset equality."""
    report = []
    for model in models:
        left_cols = run_query(
            f"SELECT column_name, data_type FROM `{validate_project_id(project)}.{validate_identifier(left_dataset)}`.INFORMATION_SCHEMA.COLUMNS "
            f"WHERE table_name = '{validate_identifier(model)}' ORDER BY ordinal_position"
        )
        right_cols = run_query(
            f"SELECT column_name, data_type FROM `{validate_project_id(project)}.{validate_identifier(right_dataset)}`.INFORMATION_SCHEMA.COLUMNS "
            f"WHERE table_name = '{validate_identifier(model)}' ORDER BY ordinal_position"
        )
        if [tuple(r) for r in left_cols] != [tuple(r) for r in right_cols]:
            raise AssertionError(
                f"BigQuery schema disagreement for {model}: {left_cols} != {right_cols}"
            )
        left_rows = int(
            _scalar(run_query, f"SELECT COUNT(*) FROM {_fqn(project, left_dataset, model)}")
        )
        right_rows = int(
            _scalar(run_query, f"SELECT COUNT(*) FROM {_fqn(project, right_dataset, model)}")
        )
        left_only = int(
            _scalar(run_query, multiset_difference_sql(project, left_dataset, right_dataset, model))
        )
        right_only = int(
            _scalar(run_query, multiset_difference_sql(project, right_dataset, left_dataset, model))
        )
        if left_rows != right_rows or left_only or right_only:
            raise AssertionError(
                f"BigQuery multiset disagreement for {model}: rows {left_rows}/{right_rows}, "
                f"different groups {left_only}/{right_only}"
            )
        report.append(
            {
                "model": model,
                "left_rows": left_rows,
                "right_rows": right_rows,
                "left_only_groups": left_only,
                "right_only_groups": right_only,
                "exact_multiset_equal": True,
                "column_contract_equal": True,
            }
        )
    return report


def validate_bigquery_scenario(run_query, project: str, raw_dataset: str) -> dict[str, int]:
    """Run all 14 source-economic checks directly against BigQuery raw tables."""
    results = {}
    for name, sql in build_bigquery_scenario_checks(project, raw_dataset).items():
        results[name] = int(_scalar(run_query, sql))
    if any(results.values()):
        raise AssertionError(f"BigQuery source-economic verification failed: {results}")
    return results


def cross_engine_metric_parity(
    bq_rows: list[dict[str, Any]],
    oracle_rows: list[dict[str, Any]],
    *,
    oracle_engine: str = "duckdb_untouched_dbt",
    monetary_reference_source: str = EXACT_MONETARY_REFERENCE_SOURCE,
    duckdb_double_conversion_discrepancies: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Assert strict zero-tolerance Decimal parity between BigQuery mart_metric_values and independent DuckDB oracle."""
    if oracle_engine != "duckdb_untouched_dbt":
        raise ValueError(
            f"Independent DuckDB oracle required; refused oracle_engine={oracle_engine!r}"
        )
    if bq_rows is oracle_rows:
        raise ValueError(
            "Self-comparison refused: BigQuery rows and oracle rows must be independent objects"
        )

    def project(rows: list[dict[str, Any]]) -> dict[tuple[str, str], dict[str, Any]]:
        out: dict[tuple[str, str], dict[str, Any]] = {}
        for raw_row in rows:
            r = normalize_bigquery_row(raw_row)
            key = (str(r["metric_id"]), str(r["region"]))
            if key in out:
                raise AssertionError(f"Duplicate metric grain: {key}")
            out[key] = {
                "value": None if r["value"] is None else Decimal(str(r["value"])),
                "numerator": None if r.get("numerator") is None else Decimal(str(r["numerator"])),
                "denominator": None
                if r.get("denominator") is None
                else Decimal(str(r["denominator"])),
                "excluded": int(r["excluded"]),
                "unit": str(r["unit"]),
                "definition_version": str(r["definition_version"]),
                "period_start": str(r.get("period_start", "")),
                "period_end": str(r.get("period_end", "")),
            }
        return out

    bq_map = project(bq_rows)
    oracle_map = project(oracle_rows)
    if not bq_map or set(bq_map) != set(oracle_map):
        raise AssertionError(
            f"Cross-engine metric key mismatch: bq-only={set(bq_map) - set(oracle_map)}, "
            f"oracle-only={set(oracle_map) - set(bq_map)}"
        )
    mismatches = {}
    for key in sorted(bq_map):
        if bq_map[key] != oracle_map[key]:
            mismatches[f"{key[0]}:{key[1]}"] = {
                "bigquery": str(bq_map[key]),
                "oracle": str(oracle_map[key]),
            }
    if mismatches:
        raise AssertionError(f"Cross-engine financial metric drift detected: {mismatches}")
    return {
        "oracle_engine": oracle_engine,
        "monetary_reference_source": monetary_reference_source,
        "zero_tolerance_enforced": True,
        "compared_metric_rows": len(bq_map),
        "exact_decimal_parity": True,
        "mismatches": 0,
        "duckdb_published_double_conversion_discrepancies": list(
            duckdb_double_conversion_discrepancies or ()
        ),
    }


def evaluate_rbac_and_rls_outcomes(
    *,
    regional_rows: list[dict[str, Any]],
    exec_rows: list[dict[str, Any]],
    oracle_rows: list[dict[str, Any]],
    oracle_engine: str,
    positive_probes: list[dict[str, Any]],
    denied_probes: list[dict[str, Any]],
    expected_region: str = "North",
) -> dict[str, Any]:
    """Validate Authorized View + Row-Access Policy filtering AND complete positive/negative probe matrices."""
    if oracle_engine != "duckdb_untouched_dbt" or exec_rows is oracle_rows:
        raise AssertionError(
            "RBAC/RLS evaluation requires an independent DuckDB oracle (no self-comparison)"
        )
    if not regional_rows:
        raise AssertionError(
            "Regional reader observed zero rows; expected non-empty filtered partition"
        )
    observed_regions = {str(r["region"]) for r in regional_rows}
    if observed_regions != {expected_region}:
        raise AssertionError(
            f"Row-Access Policy leak: regional reader observed regions {sorted(observed_regions)}"
        )
    expected_regional_oracle = [r for r in oracle_rows if str(r["region"]) == expected_region]
    cross_engine_metric_parity(regional_rows, expected_regional_oracle, oracle_engine=oracle_engine)
    cross_engine_metric_parity(exec_rows, oracle_rows, oracle_engine=oracle_engine)

    pos_map = {p["probe"]: p.get("allowed") for p in positive_probes}
    missing_pos = [k for k in REQUIRED_POSITIVE_PROBES if pos_map.get(k) is not True]
    if missing_pos:
        raise AssertionError(f"Missing or failed positive authorization probes: {missing_pos}")

    neg_map = {p["probe"]: p.get("denied") for p in denied_probes}
    missing_neg = [k for k in REQUIRED_NEGATIVE_PROBES if neg_map.get(k) is not True]
    if missing_neg:
        raise AssertionError(f"Missing or un-denied negative authorization probes: {missing_neg}")

    return {
        "oracle_engine": oracle_engine,
        "authorized_view_boundary_verified": True,
        "regional_filter_value": expected_region,
        "regional_rows_observed": len(regional_rows),
        "exec_rows_observed": len(exec_rows),
        "positive_probes_verified": len(REQUIRED_POSITIVE_PROBES),
        "negative_denials_verified": len(REQUIRED_NEGATIVE_PROBES),
        "positive_probes": positive_probes,
        "negative_probes": denied_probes,
        "rbac_and_rls_passed": True,
    }


def evaluate_teardown_audit(
    *,
    dataset_checks: dict[str, bool],
    bucket_absent: bool,
    service_account_checks: dict[str, bool],
    custom_role_deleted: bool,
    jobs_terminated_by_principal: dict[str, int],
    provider_observations: dict[str, Any],
    expected_recorded_job_count: int = 0,
    expected_dataset_keys: tuple[str, ...] = ("raw", "build", "opt", "full", "publish", "consumer"),
    expected_sa_keys: tuple[str, ...] = CAMPAIGN_PRINCIPAL_ROLES,
) -> dict[str, Any]:
    """Verify complete resource absence, independent provider job-termination observations, and retention accounting."""
    missing_ds_keys = sorted(set(expected_dataset_keys) - set(dataset_checks))
    missing_sa_keys = sorted(set(expected_sa_keys) - set(service_account_checks))
    missing_job_principals = sorted(set(expected_sa_keys) - set(jobs_terminated_by_principal))
    if missing_ds_keys or missing_sa_keys or missing_job_principals:
        raise AssertionError(
            f"Incomplete teardown inventory: missing datasets={missing_ds_keys}, "
            f"missing SAs={missing_sa_keys}, missing job-termination principals={missing_job_principals}"
        )

    if not isinstance(provider_observations, dict) or not provider_observations:
        raise AssertionError(
            "Teardown audit requires explicit provider_observations (caller assertions refused)"
        )
    ds_status = provider_observations.get("dataset_http_status") or {}
    sa_status = provider_observations.get("service_account_http_status") or {}
    job_obs = provider_observations.get("job_termination") or {}
    if set(ds_status) != set(expected_dataset_keys) or any(
        int(v) != 404 for v in ds_status.values()
    ):
        raise AssertionError(
            f"Provider dataset observations did not confirm 404 on all 6 datasets: {ds_status}"
        )
    if int(provider_observations.get("bucket_http_status", -1)) != 404:
        raise AssertionError(
            f"Provider bucket observation did not confirm 404: {provider_observations.get('bucket_http_status')!r}"
        )
    if set(sa_status) != set(expected_sa_keys) or any(int(v) != 404 for v in sa_status.values()):
        raise AssertionError(
            f"Provider SA observations did not confirm 404 on all 4 SAs: {sa_status}"
        )
    if provider_observations.get("custom_role_status") not in ("404", "deleted"):
        raise AssertionError(
            f"Provider custom role observation did not confirm deletion: {provider_observations.get('custom_role_status')!r}"
        )
    if (
        job_obs.get("probe_source") != "provider_bigquery_api"
        or job_obs.get("all_users_active_scan_completed") is not True
    ):
        raise AssertionError(
            f"Job termination not independently established via BigQuery provider API: {job_obs}"
        )
    if int(job_obs.get("active_campaign_jobs_observed", -1)) != 0:
        raise AssertionError(f"Provider observed active campaign jobs remaining: {job_obs}")
    if job_obs.get("non_terminal_recorded_jobs"):
        raise AssertionError(
            f"Provider observed non-terminal recorded jobs: {job_obs['non_terminal_recorded_jobs']}"
        )
    if int(job_obs.get("recorded_jobs_checked_count", -1)) < int(expected_recorded_job_count):
        raise AssertionError(
            f"Provider checked {job_obs.get('recorded_jobs_checked_count')} recorded jobs "
            f"< expected {expected_recorded_job_count}"
        )

    remaining_datasets = [k for k, absent in dataset_checks.items() if not absent]
    remaining_sas = [k for k, absent in service_account_checks.items() if not absent]
    active_jobs_remaining = sum(int(v) for v in jobs_terminated_by_principal.values() if int(v) > 0)
    failed_job_audits = [k for k, v in jobs_terminated_by_principal.items() if int(v) < 0]
    zero_residual = (
        not remaining_datasets
        and bucket_absent
        and not remaining_sas
        and custom_role_deleted
        and active_jobs_remaining == 0
        and not failed_job_audits
    )
    if not zero_residual:
        raise AssertionError(
            f"Incomplete teardown: datasets={remaining_datasets}, bucket_absent={bucket_absent}, "
            f"service_accounts={remaining_sas}, custom_role_deleted={custom_role_deleted}, "
            f"active_jobs={active_jobs_remaining}, failed_job_audits={failed_job_audits}"
        )
    return {
        "datasets_confirmed_absent": sorted(dataset_checks),
        "bucket_confirmed_absent": True,
        "service_accounts_confirmed_absent": sorted(service_account_checks),
        "custom_role_confirmed_deleted": True,
        "jobs_terminated_by_principal": jobs_terminated_by_principal,
        "active_jobs_remaining": 0,
        "provider_observations": provider_observations,
        "zero_residual_confirmed": True,
        "retention_and_soft_delete": {
            "bq_max_time_travel_hours": BQ_MAX_TIME_TRAVEL_HOURS,
            "bq_failsafe_days": BQ_FAILSAFE_DAYS,
            "gcs_soft_delete_retention_seconds": GCS_SOFT_DELETE_RETENTION_SECONDS,
            "note": (
                "Confirmed 404 NotFound on all 6 datasets, 1 staging bucket, and 4 service accounts; "
                "confirmed custom telemetry role deleted and 0 active jobs independently via provider BigQuery API. "
                "GCS soft-delete is disabled (0s); BigQuery 48h time-travel + 7d fail-safe physical retention "
                "and delayed billing settlement remain distinct from active resource absence."
            ),
        },
    }
