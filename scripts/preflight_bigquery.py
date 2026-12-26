"""Phase 0 read-only Google Cloud preflight for revenue-metrics-platform BigQuery acceptance.

Performs ZERO cloud writes, ZERO API enablement, ZERO billing changes, and consumes ZERO credits.
- Rejects permission-denied / 403 responses masquerading as resource absence (always classified AMBIGUOUS).
- Cryptographically binds project_hash, run_id, location, optional plan_sha256, and timestamp via preflight_sha256.
- Leaves cloud-account preflight pending/blocked until authenticated read-only verification succeeds.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from typing import Any

from revenue_platform.bigquery_controls import (
    BIGQUERY_LOCATION_DEFAULT,
    CONSERVATIVE_CAD_PER_USD,
    GATE3_MAX_EXPENDITURE_CAD,
    MAX_EXPENDITURE_CAD,
    OPTIONAL_AUDIT_APIS,
    REQUIRED_GCP_APIS,
    US_CENTRAL1_ON_DEMAND_USD_PER_TIB,
    derive_budget_envelope,
    redact_record,
    resource_inventory,
    validate_project_id,
    validate_run_id,
)
from revenue_platform.runtime import canonical, digest


def _run_readonly(cmd: list[str], timeout: int = 20) -> dict[str, Any]:
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)
        return {
            "returncode": proc.returncode,
            "stdout": proc.stdout.strip(),
            "stderr": proc.stderr.strip(),
        }
    except FileNotFoundError:
        return {"returncode": 127, "stdout": "", "stderr": "executable_not_found"}
    except subprocess.TimeoutExpired:
        return {"returncode": 124, "stdout": "", "stderr": "command_timed_out"}


def classify_collision_probe(result: dict[str, Any]) -> str:
    """Strictly distinguish ABSENT (explicit 404/NotFound), EXISTS (rc=0), and AMBIGUOUS.

    Permission-denied / 403 / auth markers are checked FIRST so responses such as
    'Access denied: resource does not exist or you lack permission' can NEVER masquerade as ABSENT.
    """
    rc = int(result.get("returncode", -1))
    if rc == 0:
        return "EXISTS"
    if rc in (124, 127):
        return "AMBIGUOUS"
    text = (str(result.get("stderr", "")) + " " + str(result.get("stdout", ""))).lower()
    denied_or_auth_markers = (
        "permission denied",
        "permission_denied",
        "access denied",
        "forbidden",
        "403",
        "unauthorized",
        "not authorized",
        "does not have permission",
        "you do not have permission",
        "insufficient permission",
        "invalid_grant",
        "reauthentication",
        "unauthenticated",
        "gcloud auth login",
    )
    if any(marker in text for marker in denied_or_auth_markers):
        return "AMBIGUOUS"
    not_found_markers = (
        "not found",
        "not_found",
        "notfound",
        "404",
        "does not exist",
        "no such object",
        "matched no objects",
    )
    if any(marker in text for marker in not_found_markers):
        return "ABSENT"
    return "AMBIGUOUS"


def evaluate_collision_results(
    dataset_states: dict[str, str],
    bucket_state: str,
    sa_states: dict[str, str],
    *,
    custom_role_state: str = "ABSENT",
) -> dict[str, Any]:
    """Fail closed unless every dataset (6), bucket (1), SA (4), and custom role (1) is explicitly ABSENT."""
    all_states = [*dataset_states.values(), bucket_state, *sa_states.values(), custom_role_state]
    ambiguous = [s for s in all_states if s == "AMBIGUOUS"]
    existing = [s for s in all_states if s == "EXISTS"]
    collision_free = (
        len(dataset_states) == 6 and len(sa_states) == 4 and all(s == "ABSENT" for s in all_states)
    )
    return {
        "checked": True,
        "dataset_states": dataset_states,
        "bucket_state": bucket_state,
        "service_account_states": sa_states,
        "custom_role_state": custom_role_state,
        "existing_count": len(existing),
        "ambiguous_count": len(ambiguous),
        "collision_free": collision_free,
    }


def evaluate_preflight_readiness(
    gcp_readonly: dict[str, Any],
    *,
    plan_sha256: str | None = None,
) -> dict[str, Any]:
    """Require complete account preflight AND approved plan_sha256 binding before Gate 3/4."""
    blockers = []
    if not plan_sha256 or len(str(plan_sha256).strip()) != 64:
        blockers.append("missing_approved_plan_sha256_binding")
    if not gcp_readonly.get("executed"):
        blockers.append(gcp_readonly.get("reason", "preflight_not_executed"))
    if gcp_readonly.get("project_state") != "ACTIVE":
        blockers.append("project_state_not_active")
    if gcp_readonly.get("billing_enabled") is not True:
        blockers.append("billing_not_confirmed_enabled")
    if gcp_readonly.get("missing_required_apis"):
        blockers.append(f"missing_required_apis:{','.join(gcp_readonly['missing_required_apis'])}")
    collisions = gcp_readonly.get("collisions") or {}
    if not collisions.get("checked") or collisions.get("collision_free") is not True:
        blockers.append("collisions_unchecked_or_ambiguous_or_present")
    if gcp_readonly.get("owner_trial_credit_confirmed") is not True:
        blockers.append("owner_free_trial_credit_balance_pending_console_verification")
    return {
        "preflight_passed": len(blockers) == 0,
        "status": "passed" if not blockers else "pending_or_blocked",
        "blockers": blockers,
    }


def inspect_local_environment() -> dict[str, Any]:
    """Read-only inspection of local CLI tools, ADC paths, and environment variables."""
    gcloud_path = shutil.which("gcloud")
    bq_path = shutil.which("bq")
    terraform_path = shutil.which("terraform")
    adc_candidates = []
    if os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        adc_candidates.append(
            ("GOOGLE_APPLICATION_CREDENTIALS", Path(os.environ["GOOGLE_APPLICATION_CREDENTIALS"]))
        )
    appdata = os.environ.get("APPDATA")
    if appdata:
        adc_candidates.append(
            (
                "windows_default_adc",
                Path(appdata) / "gcloud" / "application_default_credentials.json",
            )
        )
    home = Path.home()
    adc_candidates.append(
        ("posix_default_adc", home / ".config" / "gcloud" / "application_default_credentials.json")
    )

    def _safe_exists(p: Path) -> bool:
        try:
            return p.exists()
        except OSError:
            return False

    adc_found = [{"source": label, "exists": _safe_exists(path)} for label, path in adc_candidates]
    google_env_keys = sorted(
        k
        for k in os.environ
        if any(tok in k.upper() for tok in ("GOOGLE", "GCP", "CLOUDSDK", "BIGQUERY", "RMP_BQ"))
    )
    return {
        "python_version": sys.version.split()[0],
        "gcloud_installed": bool(gcloud_path),
        "bq_installed": bool(bq_path),
        "terraform_installed": bool(terraform_path),
        "adc_files": adc_found,
        "google_env_var_names": google_env_keys,
    }


def inspect_gcloud_readonly(
    project_id: str | None,
    run_id: str | None,
    location: str,
    *,
    owner_trial_credit_confirmed: bool = False,
) -> dict[str, Any]:
    """Execute strictly read-only gcloud queries when gcloud is installed and authenticated."""
    gate3_env = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))
    gate4_env = derive_budget_envelope(MAX_EXPENDITURE_CAD, ("fixture", "enterprise", "stress"))
    pricing = {
        "location": location,
        "bigquery_on_demand_usd_per_tib": str(US_CENTRAL1_ON_DEMAND_USD_PER_TIB),
        "bigquery_batch_load_usd": "0.00",
        "always_free_query_tib_per_month": "1.0",
        "always_free_bq_storage_gib_per_month": "10.0",
        "always_free_gcs_storage_gib_per_month": "5.0",
        "conservative_cad_per_usd": str(CONSERVATIVE_CAD_PER_USD),
        "gate3_budget_envelope": gate3_env,
        "cumulative_campaign_budget_envelope": gate4_env,
    }

    gcloud = shutil.which("gcloud")
    if not gcloud:
        base = {
            "executed": False,
            "reason": "gcloud_not_installed_locally",
            "owner_trial_credit_confirmed": owner_trial_credit_confirmed,
            "pricing_assumptions": pricing,
            "owner_console_checks_required": [
                "Verify Billing -> Credits: remaining CAD balance, Feb 5 2027 expiry, Free Trial (un-upgraded) status",
                "Verify IAM & Admin -> Quotas (us-central1): BigQuery queries, load jobs, IAM service accounts (need 4)",
                "Run preflight_bigquery.py in authenticated Cloud Shell / gcloud with --project, --run-id, and --plan before Gate 3",
            ],
        }
        base["readiness"] = evaluate_preflight_readiness(base)
        return base

    auth_list = _run_readonly([gcloud, "auth", "list", "--format=json"])
    active_accounts = []
    if auth_list["returncode"] == 0 and auth_list["stdout"]:
        try:
            active_accounts = [
                {"status": a.get("status"), "account_present": bool(a.get("account"))}
                for a in json.loads(auth_list["stdout"])
            ]
        except json.JSONDecodeError:
            active_accounts = []

    if not project_id:
        cfg = _run_readonly([gcloud, "config", "get-value", "project"])
        detected = cfg["stdout"].strip() if cfg["returncode"] == 0 else ""
        if detected and detected != "(unset)":
            project_id = detected

    if not project_id:
        base = {
            "executed": True,
            "authenticated_accounts_count": len(active_accounts),
            "project_configured": False,
            "reason": "no_active_gcloud_project_or_--project_supplied",
            "owner_trial_credit_confirmed": owner_trial_credit_confirmed,
            "pricing_assumptions": pricing,
        }
        base["readiness"] = evaluate_preflight_readiness(base)
        return base

    validate_project_id(project_id)
    proj_res = _run_readonly([gcloud, "projects", "describe", project_id, "--format=json"])
    bill_res = _run_readonly(
        [gcloud, "billing", "projects", "describe", project_id, "--format=json"]
    )
    svc_res = _run_readonly(
        [
            gcloud,
            "services",
            "list",
            "--enabled",
            f"--project={project_id}",
            "--format=value(config.name)",
        ]
    )

    project_state = None
    if proj_res["returncode"] == 0 and proj_res["stdout"]:
        project_state = json.loads(proj_res["stdout"]).get("lifecycleState")

    billing_enabled = None
    if bill_res["returncode"] == 0 and bill_res["stdout"]:
        billing_enabled = json.loads(bill_res["stdout"]).get("billingEnabled")

    enabled_apis = set(svc_res["stdout"].splitlines()) if svc_res["returncode"] == 0 else set()
    api_status = {api: (api in enabled_apis) for api in (*REQUIRED_GCP_APIS, *OPTIONAL_AUDIT_APIS)}
    missing_apis = [api for api in REQUIRED_GCP_APIS if not api_status.get(api)]

    collisions: dict[str, Any] = {"checked": False, "collision_free": False}
    if run_id:
        inv = resource_inventory(project_id, validate_run_id(run_id), location)
        bq = shutil.which("bq")
        ds_states = {
            key: (
                "AMBIGUOUS"
                if not bq
                else classify_collision_probe(_run_readonly([bq, "show", f"{project_id}:{ds}"]))
            )
            for key, ds in inv["datasets"].items()
        }
        bucket_state = classify_collision_probe(
            _run_readonly([gcloud, "storage", "buckets", "describe", f"gs://{inv['bucket']}"])
        )
        sa_states = {
            key: classify_collision_probe(
                _run_readonly(
                    [
                        gcloud,
                        "iam",
                        "service-accounts",
                        "describe",
                        email,
                        f"--project={project_id}",
                    ]
                )
            )
            for key, email in inv["service_accounts"].items()
        }
        role_id = inv["custom_telemetry_role"].split("/")[-1]
        role_state = classify_collision_probe(
            _run_readonly([gcloud, "iam", "roles", "describe", role_id, f"--project={project_id}"])
        )
        collisions = evaluate_collision_results(
            ds_states, bucket_state, sa_states, custom_role_state=role_state
        )

    result = {
        "executed": True,
        "authenticated_accounts_count": len(active_accounts),
        "project_state": project_state,
        "billing_enabled": billing_enabled,
        "dml_merge_eligible": billing_enabled is True,
        "api_status": api_status,
        "missing_required_apis": missing_apis,
        "collisions": collisions,
        "owner_trial_credit_confirmed": owner_trial_credit_confirmed,
        "free_trial_restrictions": {
            "gpu_quota_zero": True,
            "quota_increases_blocked": True,
            "marketplace_blocked": True,
            "windows_vms_blocked": True,
            "plan_requires_any_restricted_feature": False,
        },
        "pricing_assumptions": pricing,
        "note": (
            "Read-only inspection only. Credit balance and Free Trial un-upgraded status remain pending "
            "explicit owner verification in GCP Billing -> Credits."
        ),
    }
    result["readiness"] = evaluate_preflight_readiness(result)
    return result


def build_sealed_preflight_report(
    *,
    project_id: str | None,
    run_id: str | None,
    location: str,
    plan_sha256: str | None = None,
    owner_trial_credit_confirmed: bool = False,
    gcp_readonly_override: dict[str, Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Assemble and SHA-256-seal a preflight report bound to project_hash, run_id, location, and plan_sha256."""
    checked_at = (now or datetime.now(timezone.utc)).replace(microsecond=0).isoformat()
    gcp_data = (
        dict(gcp_readonly_override)
        if gcp_readonly_override is not None
        else inspect_gcloud_readonly(
            project_id,
            run_id,
            location,
            owner_trial_credit_confirmed=owner_trial_credit_confirmed,
        )
    )
    gcp_data["readiness"] = evaluate_preflight_readiness(gcp_data, plan_sha256=plan_sha256)
    body = redact_record(
        {
            "checked_at_utc": checked_at,
            "mode": "read_only_preflight_zero_spend",
            "binding": {
                "project_hash": hashlib.sha256(project_id.encode("utf-8")).hexdigest()[:16]
                if project_id
                else None,
                "run_id": run_id,
                "location": location,
                "plan_sha256": plan_sha256,
            },
            "local_environment": inspect_local_environment(),
            "gcp_readonly": gcp_data,
        },
        project_id=project_id or "",
    )
    return {"preflight_sha256": digest(body), **body}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Phase 0 read-only GCP preflight (zero writes, zero spend)."
    )
    parser.add_argument(
        "--project", default=None, help="Optional GCP project ID for read-only inspection."
    )
    parser.add_argument(
        "--run-id", default=None, help="Optional 4-12 char run ID for collision checks."
    )
    parser.add_argument(
        "--plan", default=None, help="Optional offline plan JSON to bind preflight_sha256 against."
    )
    parser.add_argument("--location", default=BIGQUERY_LOCATION_DEFAULT)
    parser.add_argument("--output", default=None, help="Optional JSON output path.")
    parser.add_argument(
        "--owner-trial-credit-confirmed",
        action="store_true",
        help="Set ONLY after owner visually verified Free Trial credits & Feb 5 2027 expiry in Console.",
    )
    args = parser.parse_args(argv)

    project_id = args.project
    run_id = args.run_id
    location = args.location
    plan_sha256 = None
    if args.plan:
        env = json.loads(Path(args.plan).read_text(encoding="utf-8"))
        res = env["plan"]["resources"]
        project_id = project_id or res["project"]
        run_id = run_id or res["run_id"]
        location = res["location"]
        plan_sha256 = env["plan_sha256"]

    sealed = build_sealed_preflight_report(
        project_id=project_id,
        run_id=run_id,
        location=location,
        plan_sha256=plan_sha256,
        owner_trial_credit_confirmed=args.owner_trial_credit_confirmed,
    )
    rendered = canonical(sealed)
    if args.output:
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(rendered, encoding="utf-8")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
