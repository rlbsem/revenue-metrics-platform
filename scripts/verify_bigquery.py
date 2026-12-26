"""Approval-gated offline planner and native BigQuery acceptance runner.

Enforces all P0-01..P0-06 controls plus Gate 3 blocker remediations:
- ONE authoritative project-scoped campaign ledger (no --ledger override in authorized execution).
- Billable job-submission boundary guard (BigQuerySubmissionGuard) wrapping dbt builds & SDK
  queries with retries disabled (`retry=None, job_retry=None`) and immediate halt on any
  individual, Gate 3, cumulative campaign, or phase-cap expenditure breach.
- Every dbt build bound to its exact phase, settled reservation_ids, 45 node_job_bindings,
  provider job inventory, and execution outcome; legitimate non-query operations explicitly recorded.
- Approved plan_sha256 required in preflight binding; project_hash persisted in run-intent.json.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any

from revenue_platform.bigquery_acceptance import (
    RLS_POLICY_DDL_STATEMENTS,
    build_consumer_publication_statements,
    build_jobs_by_user_telemetry_sql,
    build_opportunity_keys_checkpoint_sql,
    build_pruning_probes,
    compare_model_multisets,
    compute_independent_duckdb_oracle,
    cross_engine_metric_parity,
    evaluate_rbac_and_rls_outcomes,
    extract_dbt_run_results_summary,
    is_verified_denied_probe_row,
    is_verified_rls_policy_ddl_row,
    is_verified_rls_redacted_reader_row,
    reconcile_provider_telemetry,
    validate_bigquery_scenario,
)
from revenue_platform.bigquery_controls import (
    BIGQUERY_LOCATION_DEFAULT,
    BQ_TOTAL_RETENTION_DAYS,
    BudgetExceededError,
    CONSERVATIVE_CAD_PER_USD,
    ExpenditureLedger,
    US_CENTRAL1_BQ_STORAGE_USD_PER_GIB_MONTH,
    US_CENTRAL1_GCS_STORAGE_USD_PER_GIB_MONTH,
    authoritative_campaign_ledger_path,
    bigquery_table_schema,
    build_plan,
    estimate_cost_summary,
    normalize_bigquery_row,
    verify_plan_for_execution,
    verify_preflight_binding,
)
from revenue_platform.bigquery_guard import DEFAULT_DBT_PHASE_MAX_JOBS
from revenue_platform.generator import ATTRIBUTES, generate
from revenue_platform.runtime import MODELS, ROOT, TABLES, canonical


def cmd_plan(args: argparse.Namespace) -> int:
    profiles = tuple(p.strip() for p in args.profiles.split(",") if p.strip())
    max_cad = Decimal(args.max_cad) if args.max_cad is not None else None
    envelope = build_plan(
        args.project,
        args.run_id,
        profiles=profiles,
        location=args.location,
        max_expenditure_cad=max_cad,
    )
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(canonical(envelope), encoding="utf-8")
    print(
        canonical(
            {
                "status": "planned_offline",
                "output": str(out),
                "plan_sha256": envelope["plan_sha256"],
                "gate": envelope["plan"]["gate"],
                "profiles": envelope["plan"]["profiles"],
                "approved_budget_cad": envelope["plan"]["limits"]["approved_budget_cad"],
                "derived_query_bytes_allowance": envelope["plan"]["limits"][
                    "derived_query_bytes_allowance"
                ],
                "cloud_calls_made": 0,
            }
        )
    )
    return 0


def _impersonated_credentials(target_sa: str):
    import google.auth
    from google.auth import impersonated_credentials

    source_creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    return impersonated_credentials.Credentials(
        source_credentials=source_creds,
        target_principal=target_sa,
        target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
        lifetime=1800,
    )


def _persist_run_intent(path: Path, intent: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(canonical(intent), encoding="utf-8")
    os.replace(tmp, path)


def _cancel_active_campaign_jobs(clients_by_role: dict[str, Any], run_id: str) -> dict[str, int]:
    cancelled = {}
    for role, client in clients_by_role.items():
        count = 0
        try:
            for state in ("RUNNING", "PENDING"):
                for job in client.list_jobs(state_filter=state):
                    if (job.labels or {}).get("run_id") == run_id:
                        try:
                            client.cancel_job(job.job_id)
                            count += 1
                        except Exception:
                            pass
        except Exception:
            count = -1
        cancelled[role] = count
    return cancelled


def _collect_user_telemetry(
    clients_by_role: dict[str, Any],
    *,
    run_id: str,
    location: str,
    ledger: ExpenditureLedger,
    record_job,
    phase: str | None = None,
    max_bytes: int = 100_000_000,
    labels: dict[str, str] | None = None,
    attempt: int = 1,
) -> list[dict[str, Any]]:
    """Query INFORMATION_SCHEMA.JOBS_BY_USER across principals with mandatory ledger reservation and retries disabled."""
    from google.cloud import bigquery

    sql = build_jobs_by_user_telemetry_sql(location, run_id, phase=phase)
    rows_by_id: dict[str, dict[str, Any]] = {}
    tele_phase_label = f"telemetry_{phase}" if phase else "telemetry"
    for idx, (role, client) in enumerate(clients_by_role.items()):
        res_id = f"telemetry_{phase or 'final'}_a{attempt}_{role}_{idx}"
        ledger.reserve(
            res_id,
            run_id=run_id,
            phase=tele_phase_label,
            principal=role,
            job_kind="telemetry_query",
            reserved_bytes=max_bytes,
            halt_on_breach=True,
        )
        job = None
        try:
            cfg = bigquery.QueryJobConfig(
                use_query_cache=False,
                maximum_bytes_billed=max_bytes,
                labels={**(labels or {}), "phase": tele_phase_label},
            )
            job = client.query(sql, job_config=cfg, retry=None, job_retry=None)
            record_job(job.job_id)
            result = list(job.result(retry=None))
            billed = int(job.total_bytes_billed) if job.total_bytes_billed is not None else None
            ledger.settle_succeeded(
                res_id,
                actual_bytes_billed=billed,
                job_ids=[job.job_id],
                expected_job_ids=[job.job_id],
            )
            for r in result:
                norm = normalize_bigquery_row(dict(r.items()))
                norm["principal_role"] = role
                if norm.get("job_id"):
                    rows_by_id[str(norm["job_id"])] = norm
            if phase is None and str(job.job_id) not in rows_by_id:
                rows_by_id[str(job.job_id)] = normalize_bigquery_row(
                    {
                        "job_id": str(job.job_id),
                        "job_type": "QUERY",
                        "statement_type": "SELECT",
                        "state": "DONE",
                        "error_reason": None,
                        "label_run_id": run_id,
                        "label_phase": tele_phase_label,
                        "total_bytes_processed": int(job.total_bytes_processed or 0),
                        "total_bytes_billed": billed,
                        "total_slot_ms": int(job.slot_millis or 0),
                        "cache_hit": bool(job.cache_hit) if job.cache_hit is not None else False,
                        "creation_time": job.created,
                        "start_time": job.started,
                        "end_time": job.ended,
                        "shuffle_output_bytes": 0,
                        "shuffle_output_bytes_spilled": 0,
                        "principal_role": role,
                    }
                )
        except BaseException as err:
            billed = (
                int(job.total_bytes_billed)
                if (job is not None and job.total_bytes_billed is not None)
                else None
            )
            ledger.settle_failed_or_ambiguous(
                res_id,
                actual_bytes_billed=billed,
                reason=f"telemetry_{type(err).__name__}",
                job_ids=[job.job_id] if job is not None else (),
            )
            raise
    return list(rows_by_id.values())


def extract_verified_rls_ddl_evidence(
    job: Any, *, expected_table_id: str = "published_metric_values"
) -> dict[str, Any] | None:
    """Return verified metadata-only Row-Access Policy DDL proof, or None if ANY positive invariant fails.

    Never infers zero expenditure solely from billingTier=0 or missing total_bytes_billed.
    """
    props = getattr(job, "_properties", None) or {}
    qstats = (props.get("statistics") or {}).get("query") or {}
    stmt = str(getattr(job, "statement_type", None) or qstats.get("statementType") or "").upper()
    state = str(getattr(job, "state", None) or "").upper()
    err = getattr(job, "error_result", None)
    ddl_op = str(qstats.get("ddlOperationPerformed") or "").upper()
    target_policy = qstats.get("ddlTargetRowAccessPolicy") or {}
    target_table = qstats.get("ddlTargetTable") or {}
    table_id = target_policy.get("tableId") or target_table.get("tableId")
    processed = getattr(job, "total_bytes_processed", None)
    billed = getattr(job, "total_bytes_billed", None)
    slot_ms = getattr(job, "slot_millis", None)
    billing_tier = qstats.get("billingTier")
    if (
        stmt in RLS_POLICY_DDL_STATEMENTS
        and state == "DONE"
        and err is None
        and ddl_op in ("CREATE", "DROP")
        and table_id == expected_table_id
        and processed in (None, 0)
        and billed in (None, 0)
        and slot_ms in (None, 0)
        and billing_tier in (None, 0)
    ):
        return {
            "job_id": str(getattr(job, "job_id", "")),
            "state": state,
            "error_result": None,
            "statement_type": stmt,
            "ddl_operation_performed": ddl_op,
            "ddl_target_table_id": table_id,
            "ddl_target_policy_id": target_policy.get("policyId"),
            "total_bytes_processed": processed,
            "total_bytes_billed": billed,
            "total_slot_ms": slot_ms,
            "billing_tier": billing_tier,
        }
    return None


def settle_authorized_reader_query(
    *,
    ledger: ExpenditureLedger,
    reservation_id: str,
    reader_job: Any,
    owner_bq_client: Any,
    location: str,
    expected_run_id: str,
    expected_phase: str,
    row_count: int,
) -> dict[str, Any]:
    """Settle an authorized RLS reader query against the authoritative ledger.

    1. If reader_job reports exact non-null total_bytes_billed, settles normally.
    2. If reader_job billing is redacted (None), inspects the independently attributable
       owner-visible BigQuery job record (zero permission expansion, 0 bytes).
    3. If exact billing remains unavailable even to the owner (documented BigQuery RLS
       billing-statistics redaction), verifies terminal DONE SELECT job identity, labels,
       and non-empty result, and retains the COMPLETE pre-authorized reservation as
       conservative expenditure exposure (NEVER inferring zero bytes).
    """
    jid = str(getattr(reader_job, "job_id", "") or "").strip()
    billed = (
        int(reader_job.total_bytes_billed) if reader_job.total_bytes_billed is not None else None
    )
    if billed is not None:
        rec = ledger.settle_succeeded(
            reservation_id, actual_bytes_billed=billed, job_ids=[jid], expected_job_ids=[jid]
        )
        return {"rls_redacted": False, "ledger_record": rec, "job_id": jid}

    owner_job = owner_bq_client.get_job(jid, location=location)
    owner_billed = (
        int(owner_job.total_bytes_billed) if owner_job.total_bytes_billed is not None else None
    )
    if owner_billed is not None:
        rec = ledger.settle_succeeded(
            reservation_id, actual_bytes_billed=owner_billed, job_ids=[jid], expected_job_ids=[jid]
        )
        return {
            "rls_redacted": False,
            "owner_attributed": True,
            "ledger_record": rec,
            "job_id": jid,
        }

    owner_labels = getattr(owner_job, "labels", None) or {}
    owner_state = str(getattr(owner_job, "state", "") or "").upper()
    owner_err = getattr(owner_job, "error_result", None)
    stmt = str(
        getattr(owner_job, "statement_type", None)
        or getattr(reader_job, "statement_type", None)
        or ""
    ).upper()
    if (
        owner_state != "DONE"
        or owner_err is not None
        or stmt != "SELECT"
        or owner_labels.get("run_id") != expected_run_id
        or owner_labels.get("phase") != expected_phase
        or row_count <= 0
    ):
        ledger.settle_failed_or_ambiguous(
            reservation_id,
            actual_bytes_billed=None,
            reason="unverified_missing_reader_billing_metadata",
            job_ids=[jid] if jid else (),
            halt_on_ambiguous=True,
        )
        raise RuntimeError(
            f"Refused unverified missing billing on reader job {jid}: "
            f"state={owner_state}, err={owner_err}, stmt={stmt}, labels={owner_labels}, rows={row_count}"
        )

    rec = ledger.settle_rls_redacted(
        reservation_id,
        job_id=jid,
        statement_type=stmt,
        terminal_state=owner_state,
        owner_audit_checked=True,
        owner_observed_bytes_billed=None,
    )
    return {
        "rls_redacted": True,
        "owner_audit_checked": True,
        "retained_reservation_bytes": int(rec["charged_bytes"]),
        "ledger_record": rec,
        "job_id": jid,
    }


def poll_provider_telemetry(
    fetch_attempt,
    *,
    expected_run_id: str,
    expected_job_ids: list[str] | set[str],
    ledger: ExpenditureLedger,
    expected_phase: str | None = None,
    expected_bytes_by_job_id: dict[str, int] | None = None,
    rls_redacted_job_ids: set[str] | list[str] | None = None,
    denied_probe_job_ids: set[str] | list[str] | None = None,
    initial_delay_seconds: float = 8.0,
    max_attempts: int = 5,
    poll_interval_seconds: float = 8.0,
    timeout_seconds: float = 60.0,
    sleep_fn=time.sleep,
    monotonic_fn=time.monotonic,
) -> tuple[list[dict[str, Any]], int]:
    """Bounded eventual-consistency poller for BigQuery INFORMATION_SCHEMA.JOBS_BY_USER.

    - Every poll attempt executes via `fetch_attempt(attempt)` under the authoritative ledger.
    - Immediately fails closed (no retry) on contradictory metadata (wrong run_id/phase,
      negative bytes, or billed bytes disagreeing with guard-observed QueryJob billing).
    - Recognizes verified metadata-only Row-Access Policy DDL, legitimate LOAD jobs,
      verified RLS-redacted authorized reader jobs (backed by full ledger reservations),
      and verified denied negative-authorization probe jobs.
    - Waits cleanly for missing job IDs, non-DONE states, or not-yet-finalized billing metadata
      until all expected jobs are complete, failing closed & halting ledger on timeout.
    """
    if max_attempts <= 0:
        raise ValueError("max_attempts must be positive")
    required_ids = {str(j) for j in expected_job_ids if str(j).strip()}
    if not required_ids:
        raise ValueError("expected_job_ids must be non-empty")
    rls_set = {str(j) for j in (rls_redacted_job_ids or ()) if str(j).strip()}
    denied_set = {str(j) for j in (denied_probe_job_ids or ()) if str(j).strip()}

    def _billing_exempt_or_present(row: dict[str, Any]) -> bool:
        jtype = str(row.get("job_type") or "").upper()
        if jtype == "LOAD":
            return True
        if row.get("total_bytes_billed") is not None:
            return True
        return (
            is_verified_rls_policy_ddl_row(row)
            or is_verified_rls_redacted_reader_row(row, rls_redacted_job_ids=rls_set)
            or is_verified_denied_probe_row(row, denied_probe_job_ids=denied_set)
        )

    start = monotonic_fn()
    deadline = start + timeout_seconds
    if initial_delay_seconds > 0:
        sleep_fn(initial_delay_seconds)

    merged_by_id: dict[str, dict[str, Any]] = {}
    last_gaps: dict[str, Any] = {}

    for attempt in range(1, max_attempts + 1):
        rows = fetch_attempt(attempt)
        for row in rows:
            jid = str(row.get("job_id") or "").strip()
            if not jid:
                ledger.halt("Contradictory JOBS_BY_USER telemetry: row missing job_id")
                raise RuntimeError("Contradictory JOBS_BY_USER telemetry: row missing job_id")
            if row.get("label_run_id") != expected_run_id:
                msg = (
                    f"Contradictory JOBS_BY_USER telemetry for {jid}: "
                    f"label_run_id={row.get('label_run_id')!r} != {expected_run_id!r}"
                )
                ledger.halt(msg)
                raise RuntimeError(msg)
            if expected_phase is not None and row.get("label_phase") != expected_phase:
                msg = (
                    f"Contradictory JOBS_BY_USER telemetry for {jid}: "
                    f"label_phase={row.get('label_phase')!r} != {expected_phase!r}"
                )
                ledger.halt(msg)
                raise RuntimeError(msg)
            if not str(row.get("label_phase") or "").strip():
                msg = f"Contradictory JOBS_BY_USER telemetry for {jid}: missing label_phase"
                ledger.halt(msg)
                raise RuntimeError(msg)
            billed = row.get("total_bytes_billed")
            if billed is not None and int(billed) < 0:
                msg = f"Contradictory JOBS_BY_USER telemetry for {jid}: negative total_bytes_billed={billed}"
                ledger.halt(msg)
                raise RuntimeError(msg)
            if (
                expected_bytes_by_job_id is not None
                and jid in expected_bytes_by_job_id
                and billed is not None
                and int(billed) != int(expected_bytes_by_job_id[jid])
            ):
                msg = (
                    f"Contradictory JOBS_BY_USER telemetry for {jid}: "
                    f"provider total_bytes_billed={billed} != guard observed {expected_bytes_by_job_id[jid]}"
                )
                ledger.halt(msg)
                raise RuntimeError(msg)

            prev = merged_by_id.get(jid)
            if prev is None or (
                str(row.get("state") or "").upper() == "DONE" and _billing_exempt_or_present(row)
            ):
                merged_by_id[jid] = row

        missing_ids = sorted(required_ids - set(merged_by_id))
        non_terminal = sorted(
            jid
            for jid in required_ids
            if jid in merged_by_id and str(merged_by_id[jid].get("state") or "").upper() != "DONE"
        )
        pending_billing = sorted(
            jid
            for jid in required_ids
            if jid in merged_by_id and not _billing_exempt_or_present(merged_by_id[jid])
        )
        extra_incomplete = sorted(
            jid
            for jid, r in merged_by_id.items()
            if str(r.get("state") or "").upper() != "DONE" or not _billing_exempt_or_present(r)
        )
        if not missing_ids and not non_terminal and not pending_billing and not extra_incomplete:
            return list(merged_by_id.values()), attempt

        last_gaps = {
            "attempt": attempt,
            "missing_ids": missing_ids[:10],
            "missing_count": len(missing_ids),
            "non_terminal": non_terminal[:10],
            "pending_billing": pending_billing[:10],
            "extra_incomplete": extra_incomplete[:10],
        }
        if attempt >= max_attempts or monotonic_fn() >= deadline:
            break
        remaining = max(0.0, deadline - monotonic_fn())
        sleep_fn(min(poll_interval_seconds, remaining))

    msg = (
        f"Incomplete JOBS_BY_USER telemetry after bounded polling "
        f"(phase={expected_phase or 'run_wide'}, gaps={last_gaps})"
    )
    ledger.halt(msg)
    raise RuntimeError(msg)


def _run_bq_dbt(
    workspace: Path,
    *,
    project: str,
    raw_dataset: str,
    target_dataset: str,
    location: str,
    impersonate_sa: str,
    max_bytes_billed: int,
    run_id: str,
    phase_name: str,
    ledger: ExpenditureLedger,
    builder_client: Any,
    record_job,
    labels: dict[str, str],
    threads: int = 1,
    full_refresh: bool = False,
    optimize_layout: bool = False,
    selective_pipeline: bool = False,
    prior_ingest_seq: int = 0,
    keys_table: str = "",
) -> dict[str, Any]:
    """Execute dbt inside BigQuerySubmissionGuard (per-job boundary reservation against authoritative ledger)."""
    workspace.mkdir(parents=True, exist_ok=True)
    guard_manifest_path = workspace / "phase-guard-manifest.json"
    env = os.environ.copy()
    env.update(
        RMP_BQ_PROJECT=project,
        REVENUE_RAW_SCHEMA=raw_dataset,
        RMP_BQ_TARGET_DATASET=target_dataset,
        RMP_BQ_LOCATION=location,
        RMP_BQ_IMPERSONATE_SA=impersonate_sa,
        RMP_BQ_MAX_BYTES_BILLED=str(max_bytes_billed),
        RMP_BQ_THREADS=str(threads),
        RMP_BQ_RUN_ID=run_id,
        RMP_BQ_PHASE=phase_name,
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
        PYTHONIOENCODING="utf-8",
    )
    dbt_cli_args = [
        "--no-use-colors",
        "build",
        "--project-dir",
        str(ROOT / "bigquery_dbt"),
        "--profiles-dir",
        str(ROOT / "bigquery_dbt"),
        "--target",
        "bigquery",
        "--target-path",
        str((workspace / "dbt-target").resolve()),
        "--log-path",
        str((workspace / "dbt-logs").resolve()),
        "--vars",
        json.dumps(
            {
                "arr_policy": "1.0",
                "bq_optimize_layout": optimize_layout,
                "bq_selective_pipeline": selective_pipeline,
                "bq_prior_ingest_seq": prior_ingest_seq,
                "bq_keys_table": keys_table,
            }
        ),
    ]
    if full_refresh:
        dbt_cli_args.append("--full-refresh")

    cmd = [
        sys.executable,
        "-m",
        "revenue_platform.bigquery_guard",
        "--project",
        project,
        "--run-id",
        run_id,
        "--phase",
        phase_name,
        "--principal",
        "builder",
        "--per-query-cap-bytes",
        str(max_bytes_billed),
        "--max-jobs",
        str(DEFAULT_DBT_PHASE_MAX_JOBS),
        "--manifest-out",
        str(guard_manifest_path),
        "--",
        *dbt_cli_args,
    ]
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True, encoding="utf-8")
    (workspace / "dbt-build.log").write_text(proc.stdout + proc.stderr, encoding="utf-8")

    guard_manifest = (
        json.loads(guard_manifest_path.read_text(encoding="utf-8"))
        if guard_manifest_path.exists()
        else None
    )
    if guard_manifest is not None:
        for jid in guard_manifest.get("submitted_job_ids") or []:
            record_job(jid)
    if ledger.snapshot()["ledger_halted"]:
        raise BudgetExceededError(
            f"Campaign ledger halted during guarded dbt phase {phase_name}: {ledger.snapshot().get('halt_reason')}"
        )
    if proc.returncode != 0 or not guard_manifest or guard_manifest.get("halted"):
        raise RuntimeError(
            f"Guarded BigQuery dbt build failed ({phase_name}, exit {proc.returncode}); "
            f"inspect {workspace / 'dbt-build.log'}"
        )

    summary = extract_dbt_run_results_summary(workspace / "dbt-target")
    guard_ids = set(guard_manifest["submitted_job_ids"])
    expected_bytes_by_job = {
        str(rec["job_id"]): int(rec["actual_bytes_billed"])
        for rec in guard_manifest.get("job_records") or []
        if rec.get("job_id") and rec.get("actual_bytes_billed") is not None
    }
    phase_jobs, poll_attempts = poll_provider_telemetry(
        lambda attempt: _collect_user_telemetry(
            {"builder": builder_client},
            run_id=run_id,
            location=location,
            ledger=ledger,
            record_job=record_job,
            phase=phase_name,
            max_bytes=min(max_bytes_billed, 100_000_000),
            labels=labels,
            attempt=attempt,
        ),
        expected_run_id=run_id,
        expected_job_ids=guard_ids | set(summary["dbt_job_ids"]),
        ledger=ledger,
        expected_phase=phase_name,
        expected_bytes_by_job_id=expected_bytes_by_job,
    )

    billed = sum(int(j["total_bytes_billed"]) for j in phase_jobs)
    provider_ids = sorted({str(j["job_id"]) for j in phase_jobs if j.get("job_id")})
    if not set(summary["dbt_job_ids"]).issubset(guard_ids) or not guard_ids.issubset(
        set(provider_ids)
    ):
        ledger.halt(
            f"Job inventory mismatch between dbt run_results, submission guard, and provider in {phase_name}"
        )
        raise RuntimeError(f"Job inventory mismatch in dbt phase {phase_name}")

    return {
        **summary,
        "phase": phase_name,
        "reservation_ids": list(guard_manifest["reservation_ids"]),
        "provider_job_ids": provider_ids,
        "provider_bytes_billed": billed,
        "telemetry_poll_attempts": poll_attempts,
    }


def cmd_execute(args: argparse.Namespace) -> int:
    envelope = json.loads(Path(args.plan).read_text(encoding="utf-8"))
    plan = verify_plan_for_execution(envelope, args.approved_sha256)
    profiles = plan["profiles"]
    if "enterprise" in profiles and not args.approve_enterprise:
        raise PermissionError(
            "Enterprise BigQuery execution requires explicit --approve-enterprise"
        )
    if "stress" in profiles and not args.approve_stress:
        raise PermissionError("Stress BigQuery execution requires explicit --approve-stress")
    if not args.preflight_report:
        raise PermissionError(
            "Live execution requires a passing, plan-bound --preflight-report JSON"
        )
    preflight = json.loads(Path(args.preflight_report).read_text(encoding="utf-8"))
    verify_preflight_binding(preflight, envelope)

    out_dir = Path(args.output)
    if out_dir.exists():
        raise FileExistsError(f"Output directory already exists; supply a fresh path: {out_dir}")
    out_dir.mkdir(parents=True, exist_ok=False)

    from google.api_core.exceptions import Forbidden, NotFound
    from google.cloud import bigquery, storage

    res = plan["resources"]
    limits = plan["limits"]
    project = res["project"]
    project_hash = hashlib.sha256(project.encode("utf-8")).hexdigest()[:16]
    run_id = res["run_id"]
    location = res["location"]
    labels = dict(res["labels"])
    sas = res["service_accounts"]
    datasets = res["datasets"]
    threads = int(limits.get("dbt_threads", 1))

    # Workstream 1: ONE authoritative project-scoped campaign ledger (no CLI override allowed).
    ledger_path = authoritative_campaign_ledger_path(project)
    if out_dir.resolve() in ledger_path.resolve().parents:
        raise ValueError(
            "Authoritative campaign ledger must reside outside per-run output directory"
        )
    ledger = ExpenditureLedger(
        ledger_path,
        project_id=project,
        cumulative_ceiling_cad=Decimal(limits["cumulative_campaign_ceiling_cad"]),
    )
    ledger.register_run(
        run_id=run_id,
        plan_sha256=envelope["plan_sha256"],
        gate=plan["gate"],
        approved_budget_cad=Decimal(limits["approved_budget_cad"]),
        non_query_reserve_cad=Decimal(limits["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(limits["derived_query_bytes_allowance"]),
    )

    intent_path = out_dir / "run-intent.json"
    run_intent: dict[str, Any] = {
        "started_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "plan_sha256": envelope["plan_sha256"],
        "project_hash": project_hash,
        "run_id": run_id,
        "profiles": profiles,
        "campaign_ledger_path": str(ledger_path),
        "status": "in_progress",
        "recorded_job_ids": [],
        "teardown_required": True,
    }
    _persist_run_intent(intent_path, run_intent)

    loader_creds = _impersonated_credentials(sas["loader"])
    builder_creds = _impersonated_credentials(sas["builder"])
    regional_creds = _impersonated_credentials(sas["regional_reader"])
    exec_creds = _impersonated_credentials(sas["exec_reader"])

    loader_bq = bigquery.Client(project=project, location=location, credentials=loader_creds)
    builder_bq = bigquery.Client(project=project, location=location, credentials=builder_creds)
    regional_bq = bigquery.Client(project=project, location=location, credentials=regional_creds)
    exec_bq = bigquery.Client(project=project, location=location, credentials=exec_creds)
    # Read-only owner client for independent job metadata inspection on RLS-redacted queries (0 bytes).
    owner_bq = bigquery.Client(project=project, location=location)
    clients_by_role = {
        "loader": loader_bq,
        "builder": builder_bq,
        "regional_reader": regional_bq,
        "exec_reader": exec_bq,
    }
    loader_gcs = storage.Client(project=project, credentials=loader_creds)
    builder_gcs = storage.Client(project=project, credentials=builder_creds)
    regional_gcs = storage.Client(project=project, credentials=regional_creds)
    exec_gcs = storage.Client(project=project, credentials=exec_creds)

    recorded_job_ids: list[str] = []
    rls_redacted_reader_jobs: list[dict[str, Any]] = []
    denied_probe_job_ids: list[str] = []
    seq = 0

    def record_job(job_id: str) -> None:
        recorded_job_ids.append(str(job_id))
        run_intent["recorded_job_ids"] = sorted(set(recorded_job_ids))
        _persist_run_intent(intent_path, run_intent)

    def make_runner(
        client: Any,
        role: str,
        max_bytes: int,
        phase_tag: str,
        non_query_sink: list[dict[str, Any]] | None = None,
    ):
        def _run(sql: str):
            nonlocal seq
            seq += 1
            res_id = f"{phase_tag}_{role}_{seq}"
            ledger.reserve(
                res_id,
                run_id=run_id,
                phase=phase_tag,
                principal=role,
                job_kind="query",
                reserved_bytes=max_bytes,
                halt_on_breach=True,
            )
            job = None
            try:
                cfg = bigquery.QueryJobConfig(
                    use_query_cache=False,
                    maximum_bytes_billed=max_bytes,
                    labels={**labels, "phase": phase_tag},
                )
                job = client.query(sql, job_config=cfg, retry=None, job_retry=None)
                record_job(job.job_id)
                result = list(job.result(retry=None))
                billed = int(job.total_bytes_billed) if job.total_bytes_billed is not None else None
                if billed is None:
                    ddl_proof = extract_verified_rls_ddl_evidence(
                        job, expected_table_id="published_metric_values"
                    )
                    if ddl_proof is not None:
                        billed = 0
                        if non_query_sink is not None:
                            non_query_sink.append(
                                {
                                    "operation_kind": "bq_rls_policy_ddl",
                                    "phase": phase_tag,
                                    "principal": role,
                                    "job_id": ddl_proof["job_id"],
                                    "statement_type": ddl_proof["statement_type"],
                                    "ddl_operation_performed": ddl_proof["ddl_operation_performed"],
                                    "ddl_target_policy_id": ddl_proof["ddl_target_policy_id"],
                                    "outcome": "succeeded",
                                }
                            )
                ledger.settle_succeeded(
                    res_id,
                    actual_bytes_billed=billed,
                    job_ids=[job.job_id],
                    expected_job_ids=[job.job_id],
                )
                return [tuple(row.values()) for row in result]
            except BaseException as err:
                billed = (
                    int(job.total_bytes_billed)
                    if (job is not None and job.total_bytes_billed is not None)
                    else None
                )
                ledger.settle_failed_or_ambiguous(
                    res_id,
                    actual_bytes_billed=billed,
                    reason=type(err).__name__,
                    job_ids=[job.job_id] if job is not None else (),
                )
                raise

        return _run

    profile_reports: dict[str, Any] = {}
    staged_bytes_total = 0
    try:
        for profile in profiles:
            max_bytes = int(limits["per_query_max_bytes_billed"][profile])
            p_dir = out_dir / profile
            source_dir = ROOT / "data" if profile == "fixture" else (p_dir / "sources")
            if profile != "fixture":
                generate(source_dir, profile)

            oracle = compute_independent_duckdb_oracle(profile, source_dir, p_dir)
            non_query_operations: list[dict[str, Any]] = []

            bucket = loader_gcs.bucket(res["bucket"])
            tables_to_load = list(TABLES) + (list(ATTRIBUTES) if profile != "fixture" else [])
            for table in tables_to_load:
                local_csv = source_dir / f"{table}.csv"
                csv_bytes = local_csv.stat().st_size
                staged_bytes_total += csv_bytes
                blob_name = f"{profile}/{table}.csv"
                bucket.blob(blob_name).upload_from_filename(str(local_csv))
                non_query_operations.append(
                    {
                        "operation_kind": "gcs_upload",
                        "phase": f"{profile}_load",
                        "principal": "loader",
                        "blob": blob_name,
                        "bytes": csv_bytes,
                        "outcome": "succeeded",
                    }
                )
                schema = [
                    bigquery.SchemaField(f["name"], f["type"], mode=f["mode"])
                    for f in bigquery_table_schema(table)
                ]
                load_job = loader_bq.load_table_from_uri(
                    f"gs://{res['bucket']}/{blob_name}",
                    f"{project}.{datasets['raw']}.{table}",
                    job_config=bigquery.LoadJobConfig(
                        schema=schema,
                        source_format=bigquery.SourceFormat.CSV,
                        skip_leading_rows=1,
                        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                        labels={**labels, "phase": f"{profile}_load"},
                    ),
                    retry=None,
                )
                record_job(load_job.job_id)
                load_job.result(retry=None)
                non_query_operations.append(
                    {
                        "operation_kind": "bq_load_job",
                        "phase": f"{profile}_load",
                        "principal": "loader",
                        "table": table,
                        "job_id": str(load_job.job_id),
                        "outcome": "succeeded",
                    }
                )

            gcs_gib = Decimal(staged_bytes_total) / Decimal(1024**3)
            gcs_cad = (
                gcs_gib
                / Decimal("30")
                * US_CENTRAL1_GCS_STORAGE_USD_PER_GIB_MONTH
                * CONSERVATIVE_CAD_PER_USD
            ).quantize(Decimal("0.0001"))
            ledger.record_non_query_charge(
                run_id=run_id,
                category="gcs_staging",
                charge_cad=gcs_cad,
                detail=f"{profile}:{staged_bytes_total}B",
            )

            builder_run = make_runner(
                builder_bq, "builder", max_bytes, f"{profile}_checks", non_query_operations
            )
            scenario_res = (
                validate_bigquery_scenario(builder_run, project, datasets["raw"])
                if profile != "fixture"
                else {}
            )

            dbt_builds = {}
            dbt_builds["arm_a_initial"] = _run_bq_dbt(
                p_dir / "arm_a_initial",
                project=project,
                raw_dataset=datasets["raw"],
                target_dataset=datasets["build"],
                location=location,
                impersonate_sa=sas["builder"],
                max_bytes_billed=max_bytes,
                run_id=run_id,
                phase_name=f"{profile}_arm_a_initial",
                ledger=ledger,
                builder_client=builder_bq,
                record_job=record_job,
                labels=labels,
                threads=threads,
                full_refresh=True,
                optimize_layout=False,
            )
            dbt_builds["arm_b_initial"] = _run_bq_dbt(
                p_dir / "arm_b_initial",
                project=project,
                raw_dataset=datasets["raw"],
                target_dataset=datasets["opt"],
                location=location,
                impersonate_sa=sas["builder"],
                max_bytes_billed=max_bytes,
                run_id=run_id,
                phase_name=f"{profile}_arm_b_initial",
                ledger=ledger,
                builder_client=builder_bq,
                record_job=record_job,
                labels=labels,
                threads=threads,
                full_refresh=True,
                optimize_layout=True,
                selective_pipeline=True,
                prior_ingest_seq=0,
            )

            keys_arm_a = f"`{project}.{datasets['build']}._rmp_opportunity_keys`"
            keys_arm_b = f"`{project}.{datasets['opt']}._rmp_opportunity_keys`"
            builder_run(
                build_opportunity_keys_checkpoint_sql(
                    project, datasets["build"], "_rmp_opportunity_keys"
                )
            )
            builder_run(
                build_opportunity_keys_checkpoint_sql(
                    project, datasets["opt"], "_rmp_opportunity_keys"
                )
            )

            late_csv = source_dir / "late_opportunity_events.csv"
            late_blob = f"{profile}/late_opportunity_events.csv"
            bucket.blob(late_blob).upload_from_filename(str(late_csv))
            non_query_operations.append(
                {
                    "operation_kind": "gcs_upload",
                    "phase": f"{profile}_late_load",
                    "principal": "loader",
                    "blob": late_blob,
                    "bytes": late_csv.stat().st_size,
                    "outcome": "succeeded",
                }
            )
            late_schema = [
                bigquery.SchemaField(f["name"], f["type"], mode=f["mode"])
                for f in bigquery_table_schema("opportunity_events")
            ]
            append_job = loader_bq.load_table_from_uri(
                f"gs://{res['bucket']}/{late_blob}",
                f"{project}.{datasets['raw']}.opportunity_events",
                job_config=bigquery.LoadJobConfig(
                    schema=late_schema,
                    source_format=bigquery.SourceFormat.CSV,
                    skip_leading_rows=1,
                    write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                    labels={**labels, "phase": f"{profile}_late_load"},
                ),
                retry=None,
            )
            record_job(append_job.job_id)
            append_job.result(retry=None)
            non_query_operations.append(
                {
                    "operation_kind": "bq_load_job",
                    "phase": f"{profile}_late_load",
                    "principal": "loader",
                    "table": "opportunity_events",
                    "job_id": str(append_job.job_id),
                    "outcome": "succeeded",
                }
            )

            dbt_builds["arm_a_incremental"] = _run_bq_dbt(
                p_dir / "arm_a_incremental",
                project=project,
                raw_dataset=datasets["raw"],
                target_dataset=datasets["build"],
                location=location,
                impersonate_sa=sas["builder"],
                max_bytes_billed=max_bytes,
                run_id=run_id,
                phase_name=f"{profile}_arm_a_incremental",
                ledger=ledger,
                builder_client=builder_bq,
                record_job=record_job,
                labels=labels,
                threads=threads,
                optimize_layout=False,
                keys_table=keys_arm_a,
            )
            dbt_builds["arm_b_incremental"] = _run_bq_dbt(
                p_dir / "arm_b_incremental",
                project=project,
                raw_dataset=datasets["raw"],
                target_dataset=datasets["opt"],
                location=location,
                impersonate_sa=sas["builder"],
                max_bytes_billed=max_bytes,
                run_id=run_id,
                phase_name=f"{profile}_arm_b_incremental",
                ledger=ledger,
                builder_client=builder_bq,
                record_job=record_job,
                labels=labels,
                threads=threads,
                optimize_layout=True,
                selective_pipeline=True,
                prior_ingest_seq=1,
                keys_table=keys_arm_b,
            )
            builder_run(
                build_opportunity_keys_checkpoint_sql(
                    project, datasets["opt"], "_rmp_opportunity_keys"
                )
            )
            dbt_builds["arm_b_replay"] = _run_bq_dbt(
                p_dir / "arm_b_replay",
                project=project,
                raw_dataset=datasets["raw"],
                target_dataset=datasets["opt"],
                location=location,
                impersonate_sa=sas["builder"],
                max_bytes_billed=max_bytes,
                run_id=run_id,
                phase_name=f"{profile}_arm_b_replay",
                ledger=ledger,
                builder_client=builder_bq,
                record_job=record_job,
                labels=labels,
                threads=threads,
                optimize_layout=True,
                selective_pipeline=True,
                prior_ingest_seq=2,
                keys_table=keys_arm_b,
            )
            dbt_builds["independent_full"] = _run_bq_dbt(
                p_dir / "independent_full",
                project=project,
                raw_dataset=datasets["raw"],
                target_dataset=datasets["full"],
                location=location,
                impersonate_sa=sas["builder"],
                max_bytes_billed=max_bytes,
                run_id=run_id,
                phase_name=f"{profile}_independent_full",
                ledger=ledger,
                builder_client=builder_bq,
                record_job=record_job,
                labels=labels,
                threads=threads,
                full_refresh=True,
                optimize_layout=False,
            )
            for b in dbt_builds.values():
                for jid in (*b["dbt_job_ids"], *b["provider_job_ids"]):
                    record_job(jid)

            arm_a_parity = compare_model_multisets(
                builder_run, project, datasets["build"], datasets["full"], MODELS
            )
            arm_b_parity = compare_model_multisets(
                builder_run, project, datasets["opt"], datasets["full"], MODELS
            )

            pub_stmts = build_consumer_publication_statements(
                project,
                datasets["opt"],
                datasets["publish"],
                regional_sa=sas["regional_reader"],
                exec_sa=sas["exec_reader"],
                regional_value=res["regional_rls_value"],
            )
            for stmt in pub_stmts.values():
                builder_run(stmt)

            peak_bq_gib = (
                Decimal("0.05")
                if profile == "fixture"
                else (Decimal("6.5") if profile == "enterprise" else Decimal("20.0"))
            )
            bq_storage_cad = (
                peak_bq_gib
                * BQ_TOTAL_RETENTION_DAYS
                / Decimal("30")
                * US_CENTRAL1_BQ_STORAGE_USD_PER_GIB_MONTH
                * CONSERVATIVE_CAD_PER_USD
            ).quantize(Decimal("0.0001"))
            ledger.record_non_query_charge(
                run_id=run_id,
                category="bq_9d_storage_retention",
                charge_cad=bq_storage_cad,
                detail=f"{profile}:{peak_bq_gib}GiB*9d",
            )

            sample_acct = "A1" if profile == "fixture" else "A000200"
            pruning: dict[str, dict[str, Any]] = {}
            for arm_name, ds in (
                ("unoptimized", datasets["build"]),
                ("optimized", datasets["opt"]),
            ):
                pruning[arm_name] = {}
                for probe_name, sql in build_pruning_probes(project, ds, sample_acct).items():
                    seq += 1
                    rid = f"prune_{profile}_{arm_name}_{probe_name}_{seq}"
                    ledger.reserve(
                        rid,
                        run_id=run_id,
                        phase=f"{profile}_pruning",
                        principal="builder",
                        job_kind="pruning_probe",
                        reserved_bytes=max_bytes,
                        halt_on_breach=True,
                    )
                    j = builder_bq.query(
                        sql,
                        job_config=bigquery.QueryJobConfig(
                            use_query_cache=False,
                            maximum_bytes_billed=max_bytes,
                            labels={**labels, "phase": f"{profile}_pruning"},
                        ),
                        retry=None,
                        job_retry=None,
                    )
                    record_job(j.job_id)
                    rows = list(j.result(retry=None))
                    billed = int(j.total_bytes_billed) if j.total_bytes_billed is not None else None
                    ledger.settle_succeeded(
                        rid,
                        actual_bytes_billed=billed,
                        job_ids=[j.job_id],
                        expected_job_ids=[j.job_id],
                    )
                    pruning[arm_name][probe_name] = {
                        "job_id": j.job_id,
                        "rows": len(rows),
                        "total_bytes_processed": int(j.total_bytes_processed or 0),
                        "total_bytes_billed": int(j.total_bytes_billed or 0),
                        "total_slot_ms": int(j.slot_millis or 0),
                    }

            def fetch_reader_dicts(client: Any, role: str, sql: str) -> list[dict[str, Any]]:
                nonlocal seq
                seq += 1
                rid = f"read_{profile}_{role}_{seq}"
                rbac_phase = f"{profile}_rbac"
                ledger.reserve(
                    rid,
                    run_id=run_id,
                    phase=rbac_phase,
                    principal=role,
                    job_kind="reader_query",
                    reserved_bytes=max_bytes,
                    halt_on_breach=True,
                )
                j = None
                try:
                    j = client.query(
                        sql,
                        job_config=bigquery.QueryJobConfig(
                            use_query_cache=False,
                            maximum_bytes_billed=max_bytes,
                            labels={**labels, "phase": rbac_phase},
                        ),
                        retry=None,
                        job_retry=None,
                    )
                    record_job(j.job_id)
                    rows = [normalize_bigquery_row(dict(r.items())) for r in j.result(retry=None)]
                    outcome = settle_authorized_reader_query(
                        ledger=ledger,
                        reservation_id=rid,
                        reader_job=j,
                        owner_bq_client=owner_bq,
                        location=location,
                        expected_run_id=run_id,
                        expected_phase=rbac_phase,
                        row_count=len(rows),
                    )
                    if outcome.get("rls_redacted"):
                        rls_redacted_reader_jobs.append(
                            {
                                "job_id": outcome["job_id"],
                                "reservation_id": rid,
                                "principal": role,
                                "phase": rbac_phase,
                                "owner_audit_checked": True,
                                "retained_reservation_bytes": outcome["retained_reservation_bytes"],
                            }
                        )
                    return rows
                except BaseException as err:
                    if rid in ledger.snapshot()["active_reservations"]:
                        billed = (
                            int(j.total_bytes_billed)
                            if (j is not None and j.total_bytes_billed is not None)
                            else None
                        )
                        ledger.settle_failed_or_ambiguous(
                            rid,
                            actual_bytes_billed=billed,
                            reason=f"reader_{type(err).__name__}",
                            job_ids=[j.job_id] if j is not None else (),
                        )
                    raise

            view_fqn = f"`{project}.{datasets['consumer']}.v_published_metric_values`"
            regional_rows = fetch_reader_dicts(
                regional_bq,
                "regional_reader",
                f"SELECT * FROM {view_fqn} ORDER BY metric_id, region",
            )
            exec_rows = fetch_reader_dicts(
                exec_bq, "exec_reader", f"SELECT * FROM {view_fqn} ORDER BY metric_id, region"
            )

            positive_probes = [
                {"probe": "loader_gcs_upload_and_raw_load", "principal": "loader", "allowed": True},
                {
                    "probe": "builder_raw_read_and_target_write",
                    "principal": "builder",
                    "allowed": True,
                },
                {
                    "probe": "regional_reader_authorized_view_north_only",
                    "principal": "regional_reader",
                    "allowed": len(regional_rows) > 0,
                },
                {
                    "probe": "exec_reader_authorized_view_all_regions",
                    "principal": "exec_reader",
                    "allowed": len(exec_rows) > 0,
                },
            ]

            denied_probes = []
            for probe_name, role, client, sql in (
                (
                    "regional_reader_publish_direct_read",
                    "regional_reader",
                    regional_bq,
                    f"SELECT COUNT(*) FROM `{project}.{datasets['publish']}.published_metric_values`",
                ),
                (
                    "exec_reader_publish_direct_read",
                    "exec_reader",
                    exec_bq,
                    f"SELECT COUNT(*) FROM `{project}.{datasets['publish']}.published_metric_values`",
                ),
                (
                    "regional_reader_raw_read",
                    "regional_reader",
                    regional_bq,
                    f"SELECT COUNT(*) FROM `{project}.{datasets['raw']}.account_history`",
                ),
                (
                    "regional_reader_build_read",
                    "regional_reader",
                    regional_bq,
                    f"SELECT COUNT(*) FROM `{project}.{datasets['build']}.mart_metric_values`",
                ),
                (
                    "regional_reader_publish_delete",
                    "regional_reader",
                    regional_bq,
                    f"DELETE FROM `{project}.{datasets['publish']}.published_metric_values` WHERE TRUE",
                ),
                (
                    "exec_reader_raw_read",
                    "exec_reader",
                    exec_bq,
                    f"SELECT COUNT(*) FROM `{project}.{datasets['raw']}.account_history`",
                ),
                (
                    "exec_reader_build_read",
                    "exec_reader",
                    exec_bq,
                    f"SELECT COUNT(*) FROM `{project}.{datasets['build']}.mart_metric_values`",
                ),
                (
                    "exec_reader_publish_delete",
                    "exec_reader",
                    exec_bq,
                    f"DELETE FROM `{project}.{datasets['publish']}.published_metric_values` WHERE TRUE",
                ),
                (
                    "builder_raw_delete",
                    "builder",
                    builder_bq,
                    f"DELETE FROM `{project}.{datasets['raw']}.coverage` WHERE FALSE",
                ),
                (
                    "loader_build_read",
                    "loader",
                    loader_bq,
                    f"SELECT COUNT(*) FROM `{project}.{datasets['build']}.mart_metric_values`",
                ),
                (
                    "loader_publish_read",
                    "loader",
                    loader_bq,
                    f"SELECT COUNT(*) FROM `{project}.{datasets['publish']}.published_metric_values`",
                ),
            ):
                seq += 1
                rid = f"neg_{profile}_{probe_name}_{seq}"
                ledger.reserve(
                    rid,
                    run_id=run_id,
                    phase=f"{profile}_neg_auth",
                    principal=role,
                    job_kind="negative_auth_probe",
                    reserved_bytes=max_bytes,
                    halt_on_breach=True,
                )
                j = None
                try:
                    j = client.query(
                        sql,
                        job_config=bigquery.QueryJobConfig(
                            use_query_cache=False,
                            maximum_bytes_billed=max_bytes,
                            labels={**labels, "phase": f"{profile}_neg_auth"},
                        ),
                        retry=None,
                        job_retry=None,
                    )
                    record_job(j.job_id)
                    list(j.result(retry=None))
                    billed = int(j.total_bytes_billed) if j.total_bytes_billed is not None else None
                    ledger.settle_succeeded(
                        rid,
                        actual_bytes_billed=billed,
                        job_ids=[j.job_id],
                        expected_job_ids=[j.job_id],
                    )
                    denied_probes.append({"probe": probe_name, "principal": role, "denied": False})
                except (Forbidden, NotFound) as err:
                    if j is not None and getattr(j, "job_id", None):
                        denied_probe_job_ids.append(str(j.job_id))
                        processed_denied = getattr(j, "total_bytes_processed", None)
                        billed_denied = (
                            int(j.total_bytes_billed)
                            if j.total_bytes_billed is not None
                            else (0 if processed_denied in (None, 0) else None)
                        )
                        ledger.settle_failed_or_ambiguous(
                            rid,
                            actual_bytes_billed=billed_denied,
                            reason=type(err).__name__,
                            job_ids=[str(j.job_id)],
                            halt_on_ambiguous=(billed_denied is None),
                        )
                        non_query_operations.append(
                            {
                                "operation_kind": "bq_denied_probe_job",
                                "phase": f"{profile}_neg_auth",
                                "principal": role,
                                "probe": probe_name,
                                "job_id": str(j.job_id),
                                "error_type": type(err).__name__,
                                "outcome": "denied",
                            }
                        )
                    else:
                        ledger.settle_failed_or_ambiguous(
                            rid,
                            actual_bytes_billed=0,
                            reason=type(err).__name__,
                            halt_on_ambiguous=False,
                        )
                        non_query_operations.append(
                            {
                                "operation_kind": "bq_denied_probe_pre_job",
                                "phase": f"{profile}_neg_auth",
                                "principal": role,
                                "probe": probe_name,
                                "error_type": type(err).__name__,
                                "outcome": "denied",
                            }
                        )
                    denied_probes.append(
                        {
                            "probe": probe_name,
                            "principal": role,
                            "denied": True,
                            "error_type": type(err).__name__,
                        }
                    )

            for probe_name, role, gcs_cli in (
                ("builder_gcs_staging_read", "builder", builder_gcs),
                ("regional_reader_gcs_staging_read", "regional_reader", regional_gcs),
                ("exec_reader_gcs_staging_read", "exec_reader", exec_gcs),
            ):
                try:
                    list(gcs_cli.list_blobs(res["bucket"], max_results=1))
                    denied_probes.append({"probe": probe_name, "principal": role, "denied": False})
                except (Forbidden, NotFound) as err:
                    denied_probes.append(
                        {
                            "probe": probe_name,
                            "principal": role,
                            "denied": True,
                            "error_type": type(err).__name__,
                        }
                    )
                    non_query_operations.append(
                        {
                            "operation_kind": "gcs_denied_probe",
                            "phase": f"{profile}_neg_auth",
                            "principal": role,
                            "probe": probe_name,
                            "error_type": type(err).__name__,
                            "outcome": "denied",
                        }
                    )

            oracle_parity = cross_engine_metric_parity(
                exec_rows,
                oracle["metrics"],
                oracle_engine=oracle["oracle_engine"],
                monetary_reference_source=oracle["monetary_reference_source"],
                duckdb_double_conversion_discrepancies=oracle.get(
                    "duckdb_published_double_conversion_discrepancies"
                ),
            )
            rbac_report = evaluate_rbac_and_rls_outcomes(
                regional_rows=regional_rows,
                exec_rows=exec_rows,
                oracle_rows=oracle["metrics"],
                oracle_engine=oracle["oracle_engine"],
                positive_probes=positive_probes,
                denied_probes=denied_probes,
                expected_region=res["regional_rls_value"],
            )

            profile_reports[profile] = {
                "scenario_checks": scenario_res,
                "dbt_builds": dbt_builds,
                "non_query_operations": non_query_operations,
                "arm_a_parity": arm_a_parity,
                "arm_b_parity": arm_b_parity,
                "cross_engine_oracle": oracle_parity,
                "pruning_comparison": pruning,
                "rbac_and_rls": rbac_report,
                "exec_metrics": exec_rows,
            }

        rls_redacted_ids = {r["job_id"] for r in rls_redacted_reader_jobs}
        denied_ids = set(denied_probe_job_ids)
        expected_run_jobs = set(recorded_job_ids)
        telemetry_rows, final_tele_attempts = poll_provider_telemetry(
            lambda attempt: _collect_user_telemetry(
                clients_by_role,
                run_id=run_id,
                location=location,
                ledger=ledger,
                record_job=record_job,
                labels=labels,
                attempt=attempt,
            ),
            expected_run_id=run_id,
            expected_job_ids=expected_run_jobs,
            ledger=ledger,
            rls_redacted_job_ids=rls_redacted_ids,
            denied_probe_job_ids=denied_ids,
        )
        telemetry_summary = reconcile_provider_telemetry(
            telemetry_rows,
            recorded_job_ids,
            expected_run_id=run_id,
            rls_redacted_job_ids=rls_redacted_ids,
            denied_probe_job_ids=denied_ids,
        )
        telemetry_summary["final_telemetry_poll_attempts"] = final_tele_attempts
        ledger_snap = ledger.snapshot()
        run_settled_bytes = sum(
            int(e["charged_bytes"])
            for e in ledger_snap["settled_entries"]
            if e.get("run_id") == run_id
        )
        run_rls_redacted_bytes = sum(
            int(e["charged_bytes"])
            for e in ledger_snap["settled_entries"]
            if e.get("run_id") == run_id
            and e.get("outcome") == "succeeded_rls_billing_redacted_reservation_retained"
        )
        cost_summary = estimate_cost_summary(
            max(
                run_settled_bytes,
                int(telemetry_summary["confirmed_bytes_billed"]) + run_rls_redacted_bytes,
            ),
            approved_budget_cad=Decimal(limits["approved_budget_cad"]),
            ambiguous_or_failed_bytes=int(ledger_snap["ambiguous_or_failed_held_bytes"]),
        )
        cost_summary["confirmed_billed_bytes"] = int(telemetry_summary["confirmed_bytes_billed"])
        cost_summary["rls_redacted_reserved_bytes"] = run_rls_redacted_bytes
        cost_summary["campaign_total_exposed_cad"] = ledger_snap["total_exposed_cad"]
        cost_summary["gate3_total_exposed_cad"] = ledger_snap["gate3_total_exposed_cad"]

        acceptance = {
            "status": "passed",
            "plan_sha256": envelope["plan_sha256"],
            "source_sha256": plan["source_sha256"],
            "run_id": run_id,
            "gate": plan["gate"],
            "profiles_executed": profiles,
            "profiles": profile_reports,
            "recorded_job_ids": sorted(set(recorded_job_ids)),
            "rls_redacted_reader_jobs": rls_redacted_reader_jobs,
            "denied_probe_job_ids": sorted(denied_ids),
            "telemetry_summary": telemetry_summary,
            "cost_summary": cost_summary,
        }
        (out_dir / "acceptance.json").write_text(canonical(acceptance), encoding="utf-8")
        (out_dir / "jobs-telemetry.json").write_text(canonical(telemetry_rows), encoding="utf-8")
        (out_dir / "expenditure-ledger.json").write_text(canonical(ledger_snap), encoding="utf-8")
        run_intent["status"] = "completed"
        _persist_run_intent(intent_path, run_intent)
        print(canonical({"status": "passed", "output": str(out_dir), "cost_summary": cost_summary}))
        return 0
    except BaseException as exc:
        if isinstance(exc, BudgetExceededError):
            run_intent["status"] = "halted_budget_breach"
        elif isinstance(exc, KeyboardInterrupt):
            run_intent["status"] = "interrupted"
        else:
            run_intent["status"] = "failed"
        run_intent["error"] = f"{type(exc).__name__}: {exc}"
        _persist_run_intent(intent_path, run_intent)
        raise
    finally:
        cancelled = _cancel_active_campaign_jobs(clients_by_role, run_id)
        run_intent["finally_cancelled_jobs"] = cancelled
        run_intent["finished_at_utc"] = (
            datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        )
        _persist_run_intent(intent_path, run_intent)
        (out_dir / "expenditure-ledger.json").write_text(
            canonical(ledger.snapshot()), encoding="utf-8"
        )


def cmd_reconcile_halt(args: argparse.Namespace) -> int:
    """Audited halt clearance after verifying prior run teardown & zero unresolved exposure."""
    plan_env = json.loads(Path(args.plan).read_text(encoding="utf-8"))
    run_intent = json.loads(Path(args.run_intent).read_text(encoding="utf-8"))
    teardown_audit = json.loads(Path(args.teardown_audit).read_text(encoding="utf-8"))
    res = plan_env["plan"]["resources"]
    project = res["project"]
    location = res["location"]
    ledger_path = authoritative_campaign_ledger_path(project)
    ledger = ExpenditureLedger(ledger_path, project_id=project)

    verified_held_ddl_jobs: list[dict[str, Any]] = []
    if args.verify_held_ddl_live:
        from google.cloud import bigquery

        snap = ledger.snapshot()
        already = set(snap.get("reconciled_held_reservation_ids") or [])
        owner_bq = bigquery.Client(project=project, location=location)
        for entry in snap.get("settled_entries", []):
            if (
                entry.get("run_id") == res["run_id"]
                and entry.get("outcome") == "ambiguous_full_reservation_retained"
                and entry.get("reservation_id") not in already
            ):
                for jid in entry.get("job_ids") or []:
                    job = owner_bq.get_job(str(jid), location=location)
                    proof = extract_verified_rls_ddl_evidence(
                        job, expected_table_id="published_metric_values"
                    )
                    if proof is not None:
                        verified_held_ddl_jobs.append(
                            {"reservation_id": entry["reservation_id"], **proof}
                        )

    resolution = ledger.clear_halt_after_reconciliation(
        reconciled_run_id=res["run_id"],
        run_intent=run_intent,
        teardown_audit=teardown_audit,
        resolution_note=args.note,
        verified_held_ddl_jobs=verified_held_ddl_jobs or None,
    )
    print(canonical({"status": "halt_cleared_after_reconciliation", "resolution": resolution}))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="BigQuery offline planner and approval-gated acceptance runner."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_plan = sub.add_parser(
        "plan", help="Generate offline SHA-256-sealed BigQuery execution plan (zero cloud calls)."
    )
    p_plan.add_argument("--project", required=True)
    p_plan.add_argument("--run-id", required=True)
    p_plan.add_argument(
        "--profiles",
        default="fixture",
        help="Comma-separated unique profiles: fixture,enterprise,stress",
    )
    p_plan.add_argument("--location", default=BIGQUERY_LOCATION_DEFAULT)
    p_plan.add_argument(
        "--max-cad", default=None, help="Override CAD budget (default: 1.00 Gate 3, 15.00 Gate 4)"
    )
    p_plan.add_argument("--output", required=True)

    p_exec = sub.add_parser("execute", help="Execute an explicitly approved BigQuery plan.")
    p_exec.add_argument("--plan", required=True)
    p_exec.add_argument("--approved-sha256", required=True)
    p_exec.add_argument("--preflight-report", required=True)
    p_exec.add_argument("--output", required=True)
    p_exec.add_argument("--approve-enterprise", action="store_true")
    p_exec.add_argument("--approve-stress", action="store_true")

    p_rec = sub.add_parser(
        "reconcile-halt", help="Audited ledger halt clearance after verified teardown."
    )
    p_rec.add_argument("--plan", required=True)
    p_rec.add_argument("--run-intent", required=True)
    p_rec.add_argument("--teardown-audit", required=True)
    p_rec.add_argument("--note", required=True)
    p_rec.add_argument(
        "--verify-held-ddl-live",
        action="store_true",
        help="Read-only provider get_job() inspection to verify held Row-Access Policy DDL reservations without reducing exposure.",
    )

    args = parser.parse_args(argv)
    if args.command == "plan":
        return cmd_plan(args)
    if args.command == "reconcile-halt":
        return cmd_reconcile_halt(args)
    return cmd_execute(args)


if __name__ == "__main__":
    raise SystemExit(main())
