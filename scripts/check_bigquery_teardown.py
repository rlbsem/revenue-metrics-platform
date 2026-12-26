"""Independent post-teardown zero-residual verification bound to approved campaign & provider observations.

Performs strictly read-only provider verification:
1. Verifies plan_sha256 integrity AND run-intent.json binding before auditing.
2. Requires explicit 404 NotFound across ALL 6 datasets, 1 staging bucket, and 4 service accounts,
   and confirmed deletion of the custom telemetry role (403 Forbidden raises PermissionError).
3. Independently establishes job termination from the BigQuery provider API (`list_jobs(all_users=True)`
   for RUNNING/PENDING + `get_job()` terminal-state verification for all recorded campaign jobs) —
   NEVER trusting caller-supplied zero-active-job counts.
4. Seals the teardown audit with `teardown_audit_sha256` binding `plan_sha256`, `run_id`,
   `project_hash`, `run_intent_sha256`, and `provider_observations`.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any

from revenue_platform.bigquery_acceptance import CAMPAIGN_PRINCIPAL_ROLES, evaluate_teardown_audit
from revenue_platform.bigquery_controls import redact_record, verify_teardown_authorization
from revenue_platform.runtime import canonical, digest


def audit_provider_job_termination(
    bq_client: Any,
    *,
    run_id: str,
    location: str,
    sa_emails_by_role: dict[str, str],
    recorded_job_ids: list[str] | tuple[str, ...] | set[str],
) -> tuple[dict[str, int], dict[str, Any]]:
    """Independently establish zero active jobs and terminal state of recorded jobs via BigQuery API."""
    email_to_role = {email.lower(): role for role, email in sa_emails_by_role.items()}
    active_by_role: dict[str, int] = {role: 0 for role in CAMPAIGN_PRINCIPAL_ROLES}
    active_campaign_jobs = 0

    for state in ("RUNNING", "PENDING"):
        try:
            jobs = list(bq_client.list_jobs(all_users=True, state_filter=state))
        except Exception as err:
            name = type(err).__name__.lower()
            if "forbidden" in name or "permission" in str(err).lower() or "403" in str(err):
                raise PermissionError(
                    f"Permission denied listing provider {state} jobs; cannot establish job termination"
                ) from err
            raise
        for job in jobs:
            labels = getattr(job, "labels", None) or {}
            user_email = str(getattr(job, "user_email", "") or "").lower()
            role = email_to_role.get(user_email)
            if labels.get("run_id") == run_id or role is not None:
                active_campaign_jobs += 1
                if role is not None:
                    active_by_role[role] += 1
                else:
                    # Attribute unmapped campaign-labeled active job to builder so audit fails closed.
                    active_by_role["builder"] += 1

    unique_recorded = sorted({str(j) for j in recorded_job_ids if str(j).strip()})
    non_terminal: list[dict[str, str]] = []
    terminal_count = 0
    for jid in unique_recorded:
        try:
            job = bq_client.get_job(jid, location=location)
        except Exception as err:
            name = type(err).__name__.lower()
            if "forbidden" in name or "permission" in str(err).lower() or "403" in str(err):
                raise PermissionError(
                    f"Permission denied inspecting recorded job {jid}; cannot establish termination"
                ) from err
            raise
        state = str(getattr(job, "state", "") or "").upper()
        if state == "DONE":
            terminal_count += 1
        else:
            non_terminal.append({"job_id": jid, "state": state or "UNKNOWN"})

    provider_job_obs = {
        "probe_source": "provider_bigquery_api",
        "all_users_active_scan_completed": True,
        "active_campaign_jobs_observed": active_campaign_jobs,
        "recorded_jobs_checked_count": len(unique_recorded),
        "recorded_jobs_terminal_count": terminal_count,
        "non_terminal_recorded_jobs": non_terminal,
    }
    return active_by_role, provider_job_obs


def poll_service_account_absence(
    session: Any,
    *,
    project: str,
    sa_emails_by_role: dict[str, str],
    timeout_seconds: float = 30.0,
    poll_interval_seconds: float = 5.0,
    sleep_fn=time.sleep,
    monotonic_fn=time.monotonic,
) -> tuple[dict[str, bool], dict[str, int], int]:
    """Bounded read-only polling for IAM Service Account deletion propagation.

    - Fails closed IMMEDIATELY on HTTP 403 PermissionDenied or unexpected HTTP status.
    - Retries HTTP 200 (eventual deletion propagation) only within `timeout_seconds`.
    - Returns `(sa_checks, sa_http_status, attempts)` so any SA still HTTP 200 at deadline
      fails closed in `evaluate_teardown_audit()`.
    """
    deadline = monotonic_fn() + timeout_seconds
    sa_checks: dict[str, bool] = {}
    sa_http_status: dict[str, int] = {}
    pending = dict(sa_emails_by_role)
    attempts = 0

    while pending:
        attempts += 1
        still_pending: dict[str, str] = {}
        for key, email in pending.items():
            url = f"https://iam.googleapis.com/v1/projects/{project}/serviceAccounts/{email}"
            resp = session.get(url, timeout=20)
            sa_http_status[key] = resp.status_code
            if resp.status_code == 404:
                sa_checks[key] = True
            elif resp.status_code == 200:
                sa_checks[key] = False
                still_pending[key] = email
            elif resp.status_code == 403:
                raise PermissionError(
                    f"Permission denied auditing service account {key}; cannot treat as absent"
                )
            else:
                raise RuntimeError(f"Unexpected IAM audit HTTP {resp.status_code} checking {key}")
        pending = still_pending
        if not pending or monotonic_fn() >= deadline:
            break
        remaining = max(0.0, deadline - monotonic_fn())
        sleep_fn(min(poll_interval_seconds, remaining))

    return sa_checks, sa_http_status, attempts


def run_live_teardown_audit(
    plan_envelope: dict[str, Any],
    *,
    approved_sha256: str,
    run_intent: dict[str, Any],
    sa_poll_timeout_seconds: float = 30.0,
    sa_poll_interval_seconds: float = 5.0,
) -> dict[str, Any]:
    auth = verify_teardown_authorization(plan_envelope, approved_sha256, run_intent)

    from google.api_core.exceptions import Forbidden, NotFound
    from google.cloud import bigquery, storage
    import google.auth
    from google.auth.transport.requests import AuthorizedSession

    res = plan_envelope["plan"]["resources"]
    project = res["project"]
    run_id = res["run_id"]
    location = res["location"]

    bq_client = bigquery.Client(project=project, location=location)
    gcs_client = storage.Client(project=project)

    dataset_checks: dict[str, bool] = {}
    dataset_http_status: dict[str, int] = {}
    for key, ds_id in res["datasets"].items():
        try:
            bq_client.get_dataset(f"{project}.{ds_id}")
            dataset_checks[key] = False
            dataset_http_status[key] = 200
        except NotFound:
            dataset_checks[key] = True
            dataset_http_status[key] = 404
        except Forbidden as err:
            raise PermissionError(
                f"Permission denied auditing dataset {ds_id}; cannot treat as absent"
            ) from err

    try:
        gcs_client.get_bucket(res["bucket"])
        bucket_absent = False
        bucket_http_status = 200
    except NotFound:
        bucket_absent = True
        bucket_http_status = 404
    except Forbidden as err:
        raise PermissionError(
            f"Permission denied auditing bucket {res['bucket']}; cannot treat as absent"
        ) from err

    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    session = AuthorizedSession(creds)
    sa_checks, sa_http_status, sa_poll_attempts = poll_service_account_absence(
        session,
        project=project,
        sa_emails_by_role=res["service_accounts"],
        timeout_seconds=sa_poll_timeout_seconds,
        poll_interval_seconds=sa_poll_interval_seconds,
    )

    role_name = res["custom_telemetry_role"]
    role_resp = session.get(f"https://iam.googleapis.com/v1/{role_name}", timeout=20)
    if role_resp.status_code == 404:
        custom_role_deleted = True
        custom_role_status = "404"
    elif role_resp.status_code == 200:
        is_deleted = bool(role_resp.json().get("deleted") is True)
        custom_role_deleted = is_deleted
        custom_role_status = "deleted" if is_deleted else "active"
    elif role_resp.status_code == 403:
        raise PermissionError(
            f"Permission denied auditing custom role {role_name}; cannot treat as deleted"
        )
    else:
        raise RuntimeError(
            f"Unexpected IAM audit HTTP {role_resp.status_code} checking custom role"
        )

    recorded_job_ids = list(run_intent.get("recorded_job_ids") or [])
    jobs_by_principal, job_obs = audit_provider_job_termination(
        bq_client,
        run_id=run_id,
        location=location,
        sa_emails_by_role=res["service_accounts"],
        recorded_job_ids=recorded_job_ids,
    )
    provider_observations = {
        "dataset_http_status": dataset_http_status,
        "bucket_http_status": bucket_http_status,
        "service_account_http_status": sa_http_status,
        "service_account_poll_attempts": sa_poll_attempts,
        "custom_role_status": custom_role_status,
        "job_termination": job_obs,
    }

    summary = evaluate_teardown_audit(
        dataset_checks=dataset_checks,
        bucket_absent=bucket_absent,
        service_account_checks=sa_checks,
        custom_role_deleted=custom_role_deleted,
        jobs_terminated_by_principal=jobs_by_principal,
        provider_observations=provider_observations,
        expected_recorded_job_count=len(set(recorded_job_ids)),
    )
    body = redact_record(
        {
            "audited_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            "plan_sha256": auth["plan_sha256"],
            "run_id": auth["run_id"],
            "project_hash": auth["project_hash"],
            "run_intent_sha256": auth["run_intent_sha256"],
            **summary,
        },
        project_id=project,
        redacted_emails=tuple(res["service_accounts"].values()),
    )
    return {"teardown_audit_sha256": digest(body), **body}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Independently verify zero residual GCP resources and provider job termination after destroy."
    )
    parser.add_argument("--plan", required=True)
    parser.add_argument("--approved-sha256", required=True)
    parser.add_argument("--run-intent", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    envelope = json.loads(Path(args.plan).read_text(encoding="utf-8"))
    run_intent = json.loads(Path(args.run_intent).read_text(encoding="utf-8"))
    report = run_live_teardown_audit(
        envelope,
        approved_sha256=args.approved_sha256,
        run_intent=run_intent,
    )
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(canonical(report), encoding="utf-8")
    print(canonical(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
