"""Bounded, plan-bound, ownership-verified cleanup & interruption recovery driver for BigQuery runs.

1. Verifies plan_sha256 integrity AND run-intent.json campaign binding BEFORE any destructive action.
2. Cancels and awaits terminal DONE state across ALL 4 campaign principals (bounded timeout).
3. Verifies exact ownership labels and location on the staging bucket and all existing datasets
   BEFORE any destructive object delete or terraform destroy (fails closed on label mismatch).
4. Executes bounded `terraform destroy` scoped to exact project, run_id, and location.
5. Delegates to check_bigquery_teardown.py to independently verify 404 NotFound across all 6 datasets,
   1 bucket, 4 service accounts, custom telemetry role deletion, and provider BigQuery API job
   termination (never trusting caller-supplied zero counts).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
import subprocess
import time
from typing import Any

from revenue_platform.bigquery_acceptance import CAMPAIGN_PRINCIPAL_ROLES, verify_resource_ownership
from revenue_platform.bigquery_controls import verify_teardown_authorization
from revenue_platform.runtime import ROOT, canonical
from check_bigquery_teardown import run_live_teardown_audit


def cancel_and_wait_all_principals(
    clients_by_role: dict[str, Any],
    run_id: str,
    *,
    timeout_seconds: float = 60.0,
    poll_interval: float = 1.0,
) -> dict[str, int]:
    """Cancel active jobs for every campaign principal and wait (bounded) until 0 remain active."""
    deadline = time.monotonic() + timeout_seconds
    remaining: dict[str, int] = {role: -1 for role in CAMPAIGN_PRINCIPAL_ROLES}
    while True:
        all_clear = True
        for role in CAMPAIGN_PRINCIPAL_ROLES:
            client = clients_by_role.get(role)
            if client is None:
                remaining[role] = -1
                all_clear = False
                continue
            active = []
            for state in ("RUNNING", "PENDING"):
                for job in client.list_jobs(state_filter=state):
                    if (job.labels or {}).get("run_id") == run_id:
                        active.append(job)
                        try:
                            client.cancel_job(job.job_id)
                        except Exception:
                            pass
            remaining[role] = len(active)
            if active:
                all_clear = False
        if all_clear or time.monotonic() >= deadline:
            return remaining
        time.sleep(poll_interval)


def run_teardown(
    plan_path: Path,
    approved_sha256: str,
    run_intent_path: Path,
    owner_principal: str,
    output_path: Path,
    *,
    terraform_bin: str | None = None,
    cancel_timeout_seconds: float = 60.0,
    destroy_timeout_seconds: float = 300.0,
) -> dict:
    envelope = json.loads(plan_path.read_text(encoding="utf-8"))
    if not run_intent_path.exists():
        raise PermissionError(
            f"Missing required run-intent.json before teardown: {run_intent_path}"
        )
    run_intent = json.loads(run_intent_path.read_text(encoding="utf-8"))

    # 1. Verify plan integrity AND run-intent campaign binding BEFORE any destructive operation.
    verify_teardown_authorization(envelope, approved_sha256, run_intent)

    res = envelope["plan"]["resources"]
    project = res["project"]
    run_id = res["run_id"]
    location = res["location"]
    expected_labels = dict(res["labels"])
    sas = res["service_accounts"]

    import google.auth
    from google.api_core.exceptions import NotFound
    from google.auth import impersonated_credentials
    from google.cloud import bigquery, storage

    source_creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    clients_by_role = {}
    for role in CAMPAIGN_PRINCIPAL_ROLES:
        creds = impersonated_credentials.Credentials(
            source_credentials=source_creds,
            target_principal=sas[role],
            target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
            lifetime=900,
        )
        clients_by_role[role] = bigquery.Client(
            project=project, location=location, credentials=creds
        )

    # 2. Cancel and await terminal job state across ALL 4 campaign principals BEFORE destroy.
    jobs_terminated = cancel_and_wait_all_principals(
        clients_by_role, run_id, timeout_seconds=cancel_timeout_seconds
    )
    if any(v != 0 for v in jobs_terminated.values()):
        raise RuntimeError(f"Active jobs remained after bounded cancel wait: {jobs_terminated}")

    # 3. Verify ownership labels & location on all existing datasets and staging bucket BEFORE any delete.
    owner_bq = bigquery.Client(project=project, location=location)
    ownership_checks = []
    for ds_id in res["datasets"].values():
        try:
            ds = owner_bq.get_dataset(f"{project}.{ds_id}")
            ownership_checks.append(
                verify_resource_ownership(
                    "dataset",
                    ds_id,
                    observed_labels=ds.labels,
                    observed_location=ds.location,
                    expected_labels=expected_labels,
                    expected_location=location,
                )
            )
        except NotFound:
            pass

    gcs_client = storage.Client(project=project)
    deleted_blobs = 0
    try:
        bucket = gcs_client.get_bucket(res["bucket"])
        ownership_checks.append(
            verify_resource_ownership(
                "bucket",
                res["bucket"],
                observed_labels=bucket.labels,
                observed_location=bucket.location,
                expected_labels=expected_labels,
                expected_location=location,
            )
        )
        for blob in bucket.list_blobs():
            blob.delete()
            deleted_blobs += 1
    except NotFound:
        pass

    # 4. Execute bounded terraform destroy.
    tf = terraform_bin or shutil.which("terraform")
    if not tf:
        raise FileNotFoundError("terraform binary not found on PATH; pass --terraform")
    iac_dir = ROOT / "infra/bigquery-acceptance"
    cmd = [
        tf,
        "destroy",
        "-auto-approve",
        "-input=false",
        f"-var=project_id={project}",
        f"-var=run_id={run_id}",
        f"-var=location={location}",
        f"-var=owner_principal={owner_principal}",
    ]
    proc = subprocess.run(
        cmd,
        cwd=iac_dir,
        capture_output=True,
        text=True,
        timeout=destroy_timeout_seconds,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"terraform destroy failed (exit {proc.returncode}):\n{proc.stdout}\n{proc.stderr}"
        )

    # 5. Independent post-destroy provider audit (re-queries BigQuery API + 404s; seals teardown_audit_sha256).
    audit = run_live_teardown_audit(
        envelope, approved_sha256=approved_sha256, run_intent=run_intent
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(canonical(audit), encoding="utf-8")
    return audit


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Plan-bound, ownership-verified BigQuery teardown and independent provider audit."
    )
    parser.add_argument("--plan", required=True)
    parser.add_argument("--approved-sha256", required=True)
    parser.add_argument("--run-intent", required=True)
    parser.add_argument("--owner-principal", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--terraform", default=None)
    parser.add_argument("--cancel-timeout-seconds", type=float, default=60.0)
    parser.add_argument("--destroy-timeout-seconds", type=float, default=300.0)
    args = parser.parse_args(argv)
    report = run_teardown(
        Path(args.plan),
        args.approved_sha256,
        Path(args.run_intent),
        args.owner_principal,
        Path(args.output),
        terraform_bin=args.terraform,
        cancel_timeout_seconds=args.cancel_timeout_seconds,
        destroy_timeout_seconds=args.destroy_timeout_seconds,
    )
    print(canonical(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
