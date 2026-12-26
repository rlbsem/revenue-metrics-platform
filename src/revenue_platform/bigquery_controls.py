"""Offline planning, shared concurrency-safe campaign ledger, preflight binding, normalization, and preservation controls.

All planning and validation helpers here are strictly offline and execute zero cloud API calls.
Live execution requires an explicitly approved, unexpired plan digest, a cryptographically bound
read-only preflight report, and a single shared project-level ExpenditureLedger enforcing both
the CA$1 Gate 3 ceiling and the CA$15 cumulative campaign ceiling across all runs and retries.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import time
from typing import Any

from revenue_platform.generator import ATTRIBUTES
from revenue_platform.runtime import MODELS, ROOT, TABLES, canonical, digest

BIGQUERY_LOCATION_DEFAULT = "us-central1"
US_CENTRAL1_ON_DEMAND_USD_PER_TIB = Decimal("6.25")
US_CENTRAL1_BQ_STORAGE_USD_PER_GIB_MONTH = Decimal("0.020")
US_CENTRAL1_GCS_STORAGE_USD_PER_GIB_MONTH = Decimal("0.020")
CONSERVATIVE_CAD_PER_USD = Decimal("1.45")

# Retention policy enforced by infra/bigquery-acceptance/main.tf:
# 48h BigQuery time travel + 7d fail-safe = 9 days total BigQuery retention; GCS soft-delete = 0s.
BQ_MAX_TIME_TRAVEL_HOURS = 48
BQ_FAILSAFE_DAYS = 7
BQ_TOTAL_RETENTION_DAYS = Decimal("9")
GCS_SOFT_DELETE_RETENTION_SECONDS = 0

# Approved budget ceilings (CAD).
GATE3_MAX_EXPENDITURE_CAD = Decimal("1.00")
MAX_EXPENDITURE_CAD = Decimal("15.00")

# Conservative non-query operational reserve per profile (storage + 9d retention + GCS ops buffer).
PROFILE_NON_QUERY_RESERVE_CAD = {
    "fixture": Decimal("0.10"),
    "enterprise": Decimal("0.45"),
    "stress": Decimal("1.05"),
}

# Default per-query maximum_bytes_billed caps (further clamped dynamically to derived budget).
PROFILE_DEFAULT_MAX_BYTES_BILLED = {
    "fixture": 100_000_000,  # 100 MB per query
    "enterprise": 5_000_000_000,  # 5 GB per query
    "stress": 15_000_000_000,  # 15 GB per query
}

REQUIRED_GCP_APIS = (
    "bigquery.googleapis.com",
    "storage.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "cloudbilling.googleapis.com",
)

OPTIONAL_AUDIT_APIS = ("cloudasset.googleapis.com",)

DUCKDB_TO_BQ_TYPE = {
    "varchar": "STRING",
    "date": "DATE",
    "bigint": "INT64",
    "integer": "INT64",
}

FINANCIAL_DECIMAL_COLUMNS = frozenset(
    {
        "value",
        "numerator",
        "denominator",
        "bookings",
        "invoiced",
        "cash",
        "bookings_less_invoices",
        "invoices_less_cash",
    }
)

# Complete binding of every execution-relevant file (dbt, Python, scripts, Terraform, fixtures, locks).
PLAN_SOURCE_PATTERNS = (
    "bigquery_dbt/dbt_project.yml",
    "bigquery_dbt/profiles.yml",
    "bigquery_dbt/macros/*.sql",
    "bigquery_dbt/models/**/*.sql",
    "bigquery_dbt/models/*.yml",
    "bigquery_dbt/tests/*.sql",
    "src/revenue_platform/bigquery_controls.py",
    "src/revenue_platform/bigquery_guard.py",
    "src/revenue_platform/bigquery_acceptance.py",
    "src/revenue_platform/runtime.py",
    "src/revenue_platform/generator.py",
    "src/revenue_platform/scenario_checks.py",
    "scripts/verify_bigquery.py",
    "scripts/preflight_bigquery.py",
    "scripts/check_bigquery_preservation.py",
    "scripts/check_bigquery_teardown.py",
    "scripts/teardown_bigquery.py",
    "scripts/export_bigquery_evidence.py",
    "infra/bigquery-acceptance/*.tf",
    "infra/bigquery-acceptance/.terraform.lock.hcl",
    "infra/bigquery-acceptance/tests/*.tftest.hcl",
    "metrics/catalog.json",
    "profiles/*.json",
    "data/*.csv",
    "data/expected.json",
    "requirements-bigquery.lock",
)


class BudgetExceededError(RuntimeError):
    """Raised before submission when a reservation or charge would exceed approved CAD budget."""


def validate_project_id(project_id: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project_id):
        raise ValueError(f"Invalid GCP project ID: {project_id!r}")
    return project_id


def validate_run_id(run_id: str) -> str:
    if not re.fullmatch(r"[a-z0-9]{4,12}", run_id):
        raise ValueError(f"Invalid run_id {run_id!r}: use 4-12 lowercase alphanumeric characters")
    return run_id


def validate_identifier(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", name):
        raise ValueError(f"Invalid BigQuery identifier: {name!r}")
    return name


def authoritative_campaign_ledger_path(project_id: str, *, state_root: Path | None = None) -> Path:
    """ONE authoritative project-scoped campaign ledger path (rejects symlinks and out-of-root redirects)."""
    base = state_root if state_root is not None else (ROOT / ".local" / "bigquery-campaign-state")
    if base.exists() and base.is_symlink():
        raise PermissionError(f"Refusing symlinked campaign ledger directory: {base}")
    pid_hash = hashlib.sha256(validate_project_id(project_id).encode("utf-8")).hexdigest()[:12]
    path = base / f"campaign-ledger-{pid_hash}.json"
    if path.exists() and path.is_symlink():
        raise PermissionError(f"Refusing symlinked campaign ledger file: {path}")
    return path


def default_campaign_ledger_path(project_id: str, *, state_root: Path | None = None) -> Path:
    """Alias for authoritative_campaign_ledger_path preserving existing imports."""
    return authoritative_campaign_ledger_path(project_id, state_root=state_root)


def bytes_to_cad(bytes_billed: int) -> Decimal:
    """Convert BigQuery billed bytes to conservative CAD at US $6.25/TiB and 1.45 CAD/USD."""
    if bytes_billed < 0:
        raise ValueError("bytes_billed must be non-negative")
    tib = Decimal(bytes_billed) / Decimal(1024**4)
    usd = tib * US_CENTRAL1_ON_DEMAND_USD_PER_TIB
    return (usd * CONSERVATIVE_CAD_PER_USD).quantize(Decimal("0.000001"))


def derive_budget_envelope(
    approved_budget_cad: Decimal,
    profiles: tuple[str, ...] | list[str],
) -> dict[str, Any]:
    """Derive exact query-byte allowance and clamped per-query caps from approved CAD budget.

    Rejects duplicate profile selections and fails closed if the approved budget cannot cover
    conservative non-query operational reserves (storage, 48h time-travel + 7d fail-safe, GCS).
    """
    profile_list = list(profiles)
    if not profile_list or any(p not in PROFILE_DEFAULT_MAX_BYTES_BILLED for p in profile_list):
        raise ValueError(f"Unsupported profile selection: {profiles}")
    if len(set(profile_list)) != len(profile_list):
        raise ValueError(f"Duplicate profile selection rejected: {profile_list}")
    if approved_budget_cad <= 0 or approved_budget_cad > MAX_EXPENDITURE_CAD:
        raise ValueError(
            f"approved_budget_cad={approved_budget_cad} outside (0, {MAX_EXPENDITURE_CAD}]"
        )
    if profile_list == ["fixture"] and approved_budget_cad > GATE3_MAX_EXPENDITURE_CAD:
        raise ValueError(
            f"Fixture-only Gate 3 budget {approved_budget_cad} exceeds Gate 3 ceiling {GATE3_MAX_EXPENDITURE_CAD}"
        )

    non_query_reserve = sum(
        (PROFILE_NON_QUERY_RESERVE_CAD[p] for p in profile_list),
        Decimal("0.00"),
    )
    query_budget_cad = approved_budget_cad - non_query_reserve
    if query_budget_cad <= Decimal("0.05"):
        raise ValueError(
            f"Approved budget CA${approved_budget_cad} cannot bound non-query reserve CA${non_query_reserve}"
        )

    query_budget_usd = query_budget_cad / CONSERVATIVE_CAD_PER_USD
    derived_bytes = int((query_budget_usd / US_CENTRAL1_ON_DEMAND_USD_PER_TIB) * Decimal(1024**4))
    if derived_bytes <= 0:
        raise ValueError("Derived query byte allowance must be positive")

    max_single_query_share = max(10_485_760, derived_bytes // 5)
    per_query_caps = {
        p: min(PROFILE_DEFAULT_MAX_BYTES_BILLED[p], max_single_query_share) for p in profile_list
    }
    return {
        "approved_budget_cad": str(approved_budget_cad.quantize(Decimal("0.01"))),
        "cumulative_campaign_ceiling_cad": str(MAX_EXPENDITURE_CAD.quantize(Decimal("0.01"))),
        "non_query_reserve_cad": str(non_query_reserve.quantize(Decimal("0.01"))),
        "derived_query_budget_cad": str(query_budget_cad.quantize(Decimal("0.0001"))),
        "derived_query_bytes_allowance": derived_bytes,
        "per_query_max_bytes_billed": per_query_caps,
        "cad_per_usd_assumption": str(CONSERVATIVE_CAD_PER_USD),
        "on_demand_usd_per_tib": str(US_CENTRAL1_ON_DEMAND_USD_PER_TIB),
        "bq_max_time_travel_hours": BQ_MAX_TIME_TRAVEL_HOURS,
        "bq_failsafe_days": BQ_FAILSAFE_DAYS,
        "gcs_soft_delete_retention_seconds": GCS_SOFT_DELETE_RETENTION_SECONDS,
    }


@contextmanager
def _exclusive_file_lock(lock_path: Path, timeout_seconds: float = 10.0):
    """Cross-process exclusive advisory lock (Windows msvcrt / POSIX fcntl), fail-closed on timeout."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + timeout_seconds
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR)
    acquired = False
    try:
        while True:
            try:
                if os.name == "nt":
                    import msvcrt

                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Timed out acquiring campaign ledger lock: {lock_path}")
                time.sleep(0.05)
        yield
    finally:
        if acquired:
            try:
                if os.name == "nt":
                    import msvcrt

                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
        os.close(fd)


class ExpenditureLedger:
    """Single durable, concurrency-safe campaign ledger shared across Gate 3, Gate 4, and retries.

    Prevents separate output directories or repeated executions from creating independent CA$1/CA$15
    allowances. Every mutation acquires an exclusive cross-process file lock, reloads the live ledger
    from disk, enforces BOTH the active run/gate budget AND the cumulative CA$15.00 campaign ceiling
    (including non-query storage/operational reserves and actual non-query charges), and persists
    atomically before returning.
    """

    def __init__(
        self,
        path: Path,
        *,
        project_id: str,
        cumulative_ceiling_cad: Decimal = MAX_EXPENDITURE_CAD,
        lock_timeout_seconds: float = 10.0,
    ):
        self.path = Path(path)
        self.lock_path = self.path.with_suffix(".lock")
        self.project_id = validate_project_id(project_id)
        self.project_hash = hashlib.sha256(self.project_id.encode("utf-8")).hexdigest()[:16]
        self.cumulative_ceiling_cad = Decimal(cumulative_ceiling_cad)
        if self.cumulative_ceiling_cad <= 0 or self.cumulative_ceiling_cad > MAX_EXPENDITURE_CAD:
            raise ValueError(f"cumulative_ceiling_cad must be within (0, {MAX_EXPENDITURE_CAD}]")
        self.lock_timeout_seconds = lock_timeout_seconds
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            if self.path.exists():
                self._load_unlocked()
            else:
                self._init_empty_unlocked()
                self._persist_unlocked()

    def _init_empty_unlocked(self) -> None:
        self.runs: dict[str, dict[str, Any]] = {}
        self.active_reservations: dict[str, dict[str, Any]] = {}
        self.settled_entries: list[dict[str, Any]] = []
        self.non_query_entries: list[dict[str, Any]] = []
        self.halt_resolutions: list[dict[str, Any]] = []
        self.reconciled_held_reservation_ids: list[str] = []
        self.committed_query_bytes: int = 0
        self.rls_redacted_reserved_bytes: int = 0
        self.ambiguous_or_failed_held_bytes: int = 0
        self.ledger_halted: bool = False
        self.halt_reason: str | None = None

    def _load_unlocked(self) -> None:
        data = json.loads(self.path.read_text(encoding="utf-8"))
        if data["project_hash"] != self.project_hash:
            raise ValueError("Campaign ledger belongs to a different GCP project")
        if Decimal(str(data["cumulative_ceiling_cad"])) > self.cumulative_ceiling_cad:
            raise ValueError("Existing campaign ledger ceiling exceeds allowed cumulative limit")
        self.cumulative_ceiling_cad = Decimal(str(data["cumulative_ceiling_cad"]))
        self.runs = dict(data["runs"])
        self.active_reservations = dict(data["active_reservations"])
        self.settled_entries = list(data["settled_entries"])
        self.non_query_entries = list(data.get("non_query_entries", []))
        self.halt_resolutions = list(data.get("halt_resolutions", []))
        self.reconciled_held_reservation_ids = list(data.get("reconciled_held_reservation_ids", []))
        self.committed_query_bytes = int(data["committed_query_bytes"])
        self.rls_redacted_reserved_bytes = int(data.get("rls_redacted_reserved_bytes", 0))
        self.ambiguous_or_failed_held_bytes = int(data["ambiguous_or_failed_held_bytes"])
        self.ledger_halted = bool(data["ledger_halted"])
        self.halt_reason = data.get("halt_reason")

    def _campaign_non_query_exposure_cad_unlocked(self) -> Decimal:
        total = Decimal("0.00")
        for r in self.runs.values():
            reserve = Decimal(str(r["non_query_reserve_cad"]))
            actual = Decimal(str(r.get("non_query_actual_cad", "0.00")))
            total += max(reserve, actual)
        return total.quantize(Decimal("0.0001"))

    def _active_reserved_bytes_unlocked(self, run_id: str | None = None) -> int:
        return sum(
            int(r["effective_reserved_bytes"])
            for r in self.active_reservations.values()
            if run_id is None or r["run_id"] == run_id
        )

    def _run_committed_bytes_unlocked(self, run_id: str) -> int:
        return sum(int(e["charged_bytes"]) for e in self.settled_entries if e["run_id"] == run_id)

    def _campaign_total_exposed_bytes_unlocked(self) -> int:
        return self.committed_query_bytes + self._active_reserved_bytes_unlocked()

    def _campaign_total_exposed_cad_unlocked(self) -> Decimal:
        return (
            self._campaign_non_query_exposure_cad_unlocked()
            + bytes_to_cad(self._campaign_total_exposed_bytes_unlocked())
        ).quantize(Decimal("0.0001"))

    def _gate3_total_exposed_cad_unlocked(self) -> Decimal:
        """Cumulative Gate 3 exposure across all Gate 3 fixture runs/retries (never exceeds CA$1.00)."""
        g3_runs = {rid: r for rid, r in self.runs.items() if r["gate"] == "gate_3_fixture_smoke"}
        if not g3_runs:
            return Decimal("0.0000")
        non_query = sum(
            (
                max(
                    Decimal(str(r["non_query_reserve_cad"])),
                    Decimal(str(r.get("non_query_actual_cad", "0.00"))),
                )
                for r in g3_runs.values()
            ),
            Decimal("0.00"),
        )
        q_bytes = sum(
            self._run_committed_bytes_unlocked(rid) + self._active_reserved_bytes_unlocked(rid)
            for rid in g3_runs
        )
        return (non_query + bytes_to_cad(q_bytes)).quantize(Decimal("0.0001"))

    def _snapshot_unlocked(self) -> dict[str, Any]:
        total_bytes = self._campaign_total_exposed_bytes_unlocked()
        total_cad = self._campaign_total_exposed_cad_unlocked()
        g3_cad = self._gate3_total_exposed_cad_unlocked()
        confirmed_billed_bytes = max(
            0,
            self.committed_query_bytes
            - self.rls_redacted_reserved_bytes
            - self.ambiguous_or_failed_held_bytes,
        )
        return {
            "ledger_version": 2,
            "project_hash": self.project_hash,
            "cumulative_ceiling_cad": str(self.cumulative_ceiling_cad.quantize(Decimal("0.01"))),
            "gate3_ceiling_cad": str(GATE3_MAX_EXPENDITURE_CAD.quantize(Decimal("0.01"))),
            "campaign_non_query_exposure_cad": str(
                self._campaign_non_query_exposure_cad_unlocked()
            ),
            "confirmed_billed_query_bytes": confirmed_billed_bytes,
            "rls_redacted_reserved_bytes": self.rls_redacted_reserved_bytes,
            "committed_query_bytes": self.committed_query_bytes,
            "active_reserved_bytes": self._active_reserved_bytes_unlocked(),
            "ambiguous_or_failed_held_bytes": self.ambiguous_or_failed_held_bytes,
            "total_exposed_bytes": total_bytes,
            "confirmed_billed_query_cad": str(bytes_to_cad(confirmed_billed_bytes)),
            "rls_redacted_reserved_cad": str(bytes_to_cad(self.rls_redacted_reserved_bytes)),
            "committed_query_cad": str(bytes_to_cad(self.committed_query_bytes)),
            "total_exposed_cad": str(total_cad),
            "gate3_total_exposed_cad": str(g3_cad),
            "within_budget": (
                total_cad <= self.cumulative_ceiling_cad and g3_cad <= GATE3_MAX_EXPENDITURE_CAD
            ),
            "ledger_halted": self.ledger_halted,
            "halt_reason": self.halt_reason,
            "runs": self.runs,
            "active_reservations": self.active_reservations,
            "settled_entries": self.settled_entries,
            "non_query_entries": self.non_query_entries,
            "halt_resolutions": self.halt_resolutions,
            "reconciled_held_reservation_ids": self.reconciled_held_reservation_ids,
        }

    def _persist_unlocked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(canonical(self._snapshot_unlocked()), encoding="utf-8")
        os.replace(tmp, self.path)

    def _enforce_all_ceilings_unlocked(self, run_id: str, context: str) -> None:
        """Fail closed and halt ledger if individual run, Gate 3, or cumulative campaign ceiling is breached."""
        run = self.runs[run_id]
        run_exposed_bytes = self._run_committed_bytes_unlocked(
            run_id
        ) + self._active_reserved_bytes_unlocked(run_id)
        run_nq = max(
            Decimal(str(run["non_query_reserve_cad"])),
            Decimal(str(run.get("non_query_actual_cad", "0.00"))),
        )
        run_exposed_cad = (run_nq + bytes_to_cad(run_exposed_bytes)).quantize(Decimal("0.0001"))
        if run_exposed_bytes > int(
            run["derived_query_bytes_allowance"]
        ) or run_exposed_cad > Decimal(str(run["approved_budget_cad"])):
            self.ledger_halted = True
            self.halt_reason = (
                f"Individual run budget breached at {context} ({run_id}): "
                f"{run_exposed_bytes} bytes / CA${run_exposed_cad} > CA${run['approved_budget_cad']}"
            )
            self._persist_unlocked()
            raise BudgetExceededError(self.halt_reason)
        if run["gate"] == "gate_3_fixture_smoke":
            g3_cad = self._gate3_total_exposed_cad_unlocked()
            if g3_cad > GATE3_MAX_EXPENDITURE_CAD:
                self.ledger_halted = True
                self.halt_reason = f"Gate 3 cumulative ceiling breached at {context}: CA${g3_cad} > CA${GATE3_MAX_EXPENDITURE_CAD}"
                self._persist_unlocked()
                raise BudgetExceededError(self.halt_reason)
        campaign_cad = self._campaign_total_exposed_cad_unlocked()
        if campaign_cad > self.cumulative_ceiling_cad:
            self.ledger_halted = True
            self.halt_reason = f"Cumulative campaign ceiling breached at {context}: CA${campaign_cad} > CA${self.cumulative_ceiling_cad}"
            self._persist_unlocked()
            raise BudgetExceededError(self.halt_reason)

    def halt(self, reason: str) -> None:
        """Explicitly halt the campaign ledger and persist atomically."""
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            self._load_unlocked()
            self.ledger_halted = True
            self.halt_reason = reason
            self._persist_unlocked()

    def clear_halt_after_reconciliation(
        self,
        *,
        reconciled_run_id: str,
        run_intent: dict[str, Any],
        teardown_audit: dict[str, Any],
        resolution_note: str,
        verified_held_ddl_jobs: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Audited continuation after a failed run: verifies zero unresolved exposure and sealed teardown
        before clearing `ledger_halted`, while preserving 100% of prior committed spend & ceilings.

        If a prior run halted on a held metadata-only Row-Access Policy DDL reservation, callers may supply
        provider-observed `verified_held_ddl_jobs` proving the exact job was a completed, error-free
        CREATE/DROP_ROW_ACCESS_POLICY DDL statement on `published_metric_values`; the held reservation
        bytes are STILL preserved in `committed_query_bytes` (zero expenditure reduction).
        """
        reconciled_run_id = validate_run_id(reconciled_run_id)
        if not resolution_note or not resolution_note.strip():
            raise ValueError("resolution_note is required for audited halt clearance")
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            self._load_unlocked()
            if not self.ledger_halted:
                raise ValueError("Campaign ledger is not halted; nothing to reconcile")
            if reconciled_run_id not in self.runs:
                raise ValueError(f"Unknown reconciled_run_id in ledger: {reconciled_run_id}")
            if self.active_reservations:
                raise ValueError(
                    f"Cannot clear halt: {len(self.active_reservations)} unresolved active reservations remain"
                )
            already_reconciled = set(self.reconciled_held_reservation_ids)
            unreconciled_held = [
                e
                for e in self.settled_entries
                if e.get("outcome") == "ambiguous_full_reservation_retained"
                and e.get("reservation_id") not in already_reconciled
            ]
            newly_reconciled_ids: list[str] = []
            if unreconciled_held:
                ddl_by_res = {
                    str(d.get("reservation_id") or ""): d for d in (verified_held_ddl_jobs or [])
                }
                for entry in unreconciled_held:
                    rid = str(entry.get("reservation_id") or "")
                    obs = ddl_by_res.get(rid)
                    if (
                        entry.get("run_id") != reconciled_run_id
                        or obs is None
                        or str(obs.get("job_id") or "") not in set(entry.get("job_ids") or [])
                        or str(obs.get("state") or "").upper() != "DONE"
                        or obs.get("error_result") is not None
                        or str(obs.get("statement_type") or "").upper()
                        not in ("CREATE_ROW_ACCESS_POLICY", "DROP_ROW_ACCESS_POLICY")
                        or str(obs.get("ddl_operation_performed") or "").upper()
                        not in ("CREATE", "DROP")
                        or obs.get("ddl_target_table_id") != "published_metric_values"
                        or obs.get("total_bytes_processed") not in (None, 0)
                        or obs.get("total_slot_ms") not in (None, 0)
                        or obs.get("billing_tier") not in (None, 0)
                        or obs.get("total_bytes_billed") not in (None, 0)
                    ):
                        raise ValueError(
                            f"Cannot clear halt: {self.ambiguous_or_failed_held_bytes} ambiguous/unbilled bytes remain held "
                            f"(unreconciled reservation: {rid})"
                        )
                    newly_reconciled_ids.append(rid)
            elif self.ambiguous_or_failed_held_bytes > 0 and not already_reconciled:
                raise ValueError(
                    f"Cannot clear halt: {self.ambiguous_or_failed_held_bytes} ambiguous/unbilled bytes remain held"
                )
            recomputed_bytes = sum(int(e["charged_bytes"]) for e in self.settled_entries)
            if recomputed_bytes != self.committed_query_bytes:
                raise ValueError(
                    f"Cannot clear halt: committed_query_bytes={self.committed_query_bytes} != sum={recomputed_bytes}"
                )

            run_meta = self.runs[reconciled_run_id]
            if not isinstance(run_intent, dict) or not run_intent:
                raise ValueError("Valid run-intent.json is required to reconcile prior run")
            if (
                run_intent.get("run_id") != reconciled_run_id
                or run_intent.get("plan_sha256") != run_meta["plan_sha256"]
                or run_intent.get("project_hash") != self.project_hash
            ):
                raise ValueError("run-intent.json does not match reconciled run identity in ledger")
            intent_sha = digest(run_intent)

            if not isinstance(teardown_audit, dict) or not teardown_audit:
                raise ValueError("Sealed teardown-audit.json is required to reconcile prior run")
            td_sha = teardown_audit.get("teardown_audit_sha256")
            td_body = {k: v for k, v in teardown_audit.items() if k != "teardown_audit_sha256"}
            if not td_sha or digest(td_body) != td_sha:
                raise ValueError(
                    "teardown-audit.json failed teardown_audit_sha256 integrity verification"
                )
            if (
                teardown_audit.get("run_id") != reconciled_run_id
                or teardown_audit.get("plan_sha256") != run_meta["plan_sha256"]
                or teardown_audit.get("project_hash") != self.project_hash
                or teardown_audit.get("run_intent_sha256") != intent_sha
            ):
                raise ValueError(
                    "teardown-audit.json does not match reconciled run or run-intent.json"
                )
            if teardown_audit.get("zero_residual_confirmed") is not True:
                raise ValueError(
                    "Cannot clear halt: teardown-audit.json did not confirm zero residual resources"
                )
            job_obs = (teardown_audit.get("provider_observations") or {}).get(
                "job_termination"
            ) or {}
            if (
                job_obs.get("probe_source") != "provider_bigquery_api"
                or job_obs.get("all_users_active_scan_completed") is not True
                or int(job_obs.get("active_campaign_jobs_observed", -1)) != 0
                or job_obs.get("non_terminal_recorded_jobs")
                or int(job_obs.get("recorded_jobs_checked_count", -1))
                < len(set(run_intent.get("recorded_job_ids") or []))
            ):
                raise ValueError(
                    "Cannot clear halt: provider job termination not independently confirmed"
                )

            campaign_exposed = self._campaign_total_exposed_cad_unlocked()
            if campaign_exposed >= self.cumulative_ceiling_cad:
                raise BudgetExceededError(
                    f"Cannot clear halt: cumulative campaign exposure CA${campaign_exposed} >= CA${self.cumulative_ceiling_cad}"
                )
            g3_exposed = self._gate3_total_exposed_cad_unlocked()
            if (
                run_meta["gate"] == "gate_3_fixture_smoke"
                and g3_exposed >= GATE3_MAX_EXPENDITURE_CAD
            ):
                raise BudgetExceededError(
                    f"Cannot clear halt: cumulative Gate 3 exposure CA${g3_exposed} >= CA${GATE3_MAX_EXPENDITURE_CAD}"
                )

            remaining_g3 = max(
                Decimal("0.0000"),
                (GATE3_MAX_EXPENDITURE_CAD - g3_exposed).quantize(Decimal("0.0001")),
            )
            remaining_campaign = max(
                Decimal("0.0000"),
                (self.cumulative_ceiling_cad - campaign_exposed).quantize(Decimal("0.0001")),
            )
            record = {
                "reconciled_run_id": reconciled_run_id,
                "prior_halt_reason": self.halt_reason,
                "resolution_note": resolution_note.strip(),
                "run_intent_sha256": intent_sha,
                "teardown_audit_sha256": td_sha,
                "reconciled_held_ddl_reservations": newly_reconciled_ids,
                "verified_held_ddl_jobs": list(verified_held_ddl_jobs or []),
                "retained_committed_query_bytes": self.committed_query_bytes,
                "retained_ambiguous_or_failed_held_bytes": self.ambiguous_or_failed_held_bytes,
                "retained_gate3_exposed_cad": str(g3_exposed),
                "remaining_gate3_budget_cad": str(remaining_g3),
                "retained_campaign_exposed_cad": str(campaign_exposed),
                "remaining_campaign_budget_cad": str(remaining_campaign),
                "resolved_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            }
            self.reconciled_held_reservation_ids.extend(newly_reconciled_ids)
            self.halt_resolutions.append(record)
            self.ledger_halted = False
            self.halt_reason = None
            self._persist_unlocked()
            return record

    def snapshot(self) -> dict[str, Any]:
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            self._load_unlocked()
            return self._snapshot_unlocked()

    def register_run(
        self,
        *,
        run_id: str,
        plan_sha256: str,
        gate: str,
        approved_budget_cad: Decimal,
        non_query_reserve_cad: Decimal,
        derived_query_bytes_allowance: int,
    ) -> dict[str, Any]:
        """Register an execution run in the shared campaign ledger, enforcing cumulative & Gate 3 ceilings."""
        run_id = validate_run_id(run_id)
        approved = Decimal(approved_budget_cad)
        nq_reserve = Decimal(non_query_reserve_cad)
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            self._load_unlocked()
            if self.ledger_halted:
                raise BudgetExceededError(
                    f"Campaign ledger halted (fail-closed): {self.halt_reason}"
                )
            if run_id in self.runs:
                existing = self.runs[run_id]
                if existing["plan_sha256"] != plan_sha256:
                    raise ValueError(
                        f"run_id {run_id} already registered under a different plan_sha256"
                    )
                return existing
            projected_campaign_cad = self._campaign_total_exposed_cad_unlocked() + nq_reserve
            if projected_campaign_cad > self.cumulative_ceiling_cad:
                raise BudgetExceededError(
                    f"Cannot register run {run_id}: non-query reserve CA${nq_reserve} pushes cumulative "
                    f"campaign exposure to CA${projected_campaign_cad} > CA${self.cumulative_ceiling_cad}"
                )
            if gate == "gate_3_fixture_smoke":
                projected_g3 = self._gate3_total_exposed_cad_unlocked() + nq_reserve
                if projected_g3 > GATE3_MAX_EXPENDITURE_CAD:
                    raise BudgetExceededError(
                        f"Cannot register Gate 3 run {run_id}: cumulative Gate 3 exposure CA${projected_g3} > CA${GATE3_MAX_EXPENDITURE_CAD}"
                    )
            entry = {
                "run_id": run_id,
                "plan_sha256": plan_sha256,
                "gate": gate,
                "approved_budget_cad": str(approved.quantize(Decimal("0.01"))),
                "non_query_reserve_cad": str(nq_reserve.quantize(Decimal("0.01"))),
                "non_query_actual_cad": "0.0000",
                "derived_query_bytes_allowance": int(derived_query_bytes_allowance),
                "registered_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            }
            self.runs[run_id] = entry
            self._persist_unlocked()
            return entry

    def record_non_query_charge(
        self,
        *,
        run_id: str,
        category: str,
        charge_cad: Decimal,
        detail: str,
    ) -> dict[str, Any]:
        """Record actual non-query storage/operational charges and fail closed if limits are exceeded."""
        charge = Decimal(charge_cad)
        if charge < 0:
            raise ValueError("Non-query charge must be non-negative")
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            self._load_unlocked()
            if self.ledger_halted:
                raise BudgetExceededError(
                    f"Campaign ledger halted (fail-closed): {self.halt_reason}"
                )
            if run_id not in self.runs:
                raise KeyError(f"Run {run_id} not registered in campaign ledger")
            run = self.runs[run_id]
            new_actual = (Decimal(str(run["non_query_actual_cad"])) + charge).quantize(
                Decimal("0.0001")
            )
            reserve = Decimal(str(run["non_query_reserve_cad"]))
            if new_actual > reserve:
                self.ledger_halted = True
                self.halt_reason = f"Non-query expenditure CA${new_actual} exceeded reserve CA${reserve} on {run_id}/{category}"
                self._persist_unlocked()
                raise BudgetExceededError(self.halt_reason)
            run["non_query_actual_cad"] = str(new_actual)
            rec = {
                "run_id": run_id,
                "category": category,
                "charge_cad": str(charge.quantize(Decimal("0.0001"))),
                "detail": detail,
                "recorded_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            }
            self.non_query_entries.append(rec)
            self._enforce_all_ceilings_unlocked(run_id, f"non_query:{category}")
            self._persist_unlocked()
            return rec

    def reserve(
        self,
        reservation_id: str,
        *,
        run_id: str,
        phase: str,
        principal: str,
        job_kind: str,
        reserved_bytes: int,
        concurrency: int = 1,
        halt_on_breach: bool = False,
    ) -> dict[str, Any]:
        """Atomically reserve worst-case query bytes BEFORE submission under cross-process lock."""
        if reserved_bytes <= 0 or concurrency <= 0:
            raise ValueError("reserved_bytes and concurrency must be positive")
        effective_bytes = int(reserved_bytes) * int(concurrency)
        add_cad = bytes_to_cad(effective_bytes)
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            self._load_unlocked()
            if self.ledger_halted:
                raise BudgetExceededError(
                    f"Campaign ledger halted (fail-closed): {self.halt_reason}"
                )
            if run_id not in self.runs:
                raise KeyError(f"Run {run_id} must be registered before reserving budget")
            if reservation_id in self.active_reservations:
                raise ValueError(f"Duplicate active reservation_id: {reservation_id}")
            run = self.runs[run_id]
            run_exposed_bytes = (
                self._run_committed_bytes_unlocked(run_id)
                + self._active_reserved_bytes_unlocked(run_id)
                + effective_bytes
            )
            run_nq = max(
                Decimal(str(run["non_query_reserve_cad"])),
                Decimal(str(run["non_query_actual_cad"])),
            )
            run_exposed_cad = (run_nq + bytes_to_cad(run_exposed_bytes)).quantize(Decimal("0.0001"))
            breach_msg = None
            if run_exposed_bytes > int(
                run["derived_query_bytes_allowance"]
            ) or run_exposed_cad > Decimal(str(run["approved_budget_cad"])):
                breach_msg = (
                    f"Run budget exceeded for {reservation_id} ({run_id}/{phase}): "
                    f"projected {run_exposed_bytes} bytes (CA${run_exposed_cad}) > "
                    f"CA${run['approved_budget_cad']}"
                )
            elif (self._campaign_total_exposed_cad_unlocked() + add_cad).quantize(
                Decimal("0.0001")
            ) > self.cumulative_ceiling_cad:
                projected_campaign_cad = (
                    self._campaign_total_exposed_cad_unlocked() + add_cad
                ).quantize(Decimal("0.0001"))
                breach_msg = (
                    f"Cumulative campaign ceiling exceeded for {reservation_id}: "
                    f"projected CA${projected_campaign_cad} > CA${self.cumulative_ceiling_cad}"
                )
            elif run["gate"] == "gate_3_fixture_smoke":
                projected_g3 = (self._gate3_total_exposed_cad_unlocked() + add_cad).quantize(
                    Decimal("0.0001")
                )
                if projected_g3 > GATE3_MAX_EXPENDITURE_CAD:
                    breach_msg = (
                        f"Cumulative Gate 3 ceiling exceeded for {reservation_id}: "
                        f"projected CA${projected_g3} > CA${GATE3_MAX_EXPENDITURE_CAD}"
                    )
            if breach_msg is not None:
                if halt_on_breach:
                    self.ledger_halted = True
                    self.halt_reason = breach_msg
                    self._persist_unlocked()
                raise BudgetExceededError(breach_msg)
            entry = {
                "reservation_id": reservation_id,
                "run_id": run_id,
                "phase": phase,
                "principal": principal,
                "job_kind": job_kind,
                "reserved_bytes_per_unit": int(reserved_bytes),
                "concurrency": int(concurrency),
                "effective_reserved_bytes": effective_bytes,
                "reserved_cad": str(add_cad),
                "reserved_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            }
            self.active_reservations[reservation_id] = entry
            self._persist_unlocked()
            return entry

    def reserve_dbt_phase(
        self,
        reservation_id: str,
        *,
        run_id: str,
        phase: str,
        principal: str,
        expected_max_jobs: int,
        per_query_cap_bytes: int,
        threads: int = 1,
    ) -> dict[str, Any]:
        """Conservatively reserve worst-case bytes across all dbt-generated jobs + concurrency."""
        if expected_max_jobs <= 0 or threads <= 0:
            raise ValueError("expected_max_jobs and threads must be positive")
        effective_slots = max(expected_max_jobs, threads)
        return self.reserve(
            reservation_id,
            run_id=run_id,
            phase=phase,
            principal=principal,
            job_kind="dbt_phase",
            reserved_bytes=per_query_cap_bytes,
            concurrency=effective_slots,
        )

    def settle_succeeded(
        self,
        reservation_id: str,
        *,
        actual_bytes_billed: int | None,
        job_ids: list[str] | tuple[str, ...],
        expected_job_ids: list[str] | tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        """Reconcile a completed submission against provider-reported bytes billed.

        Fails closed (retaining full conservative reservation and halting ledger) if billing
        metadata is missing/incomplete or if any expected submitted job ID is absent.
        """
        missing_expected = (
            sorted(set(str(j) for j in expected_job_ids) - set(str(j) for j in job_ids))
            if expected_job_ids is not None
            else []
        )
        if (
            actual_bytes_billed is None
            or actual_bytes_billed < 0
            or not job_ids
            or missing_expected
        ):
            reason = (
                f"incomplete_job_reconciliation_missing:{len(missing_expected)}"
                if missing_expected
                else "missing_provider_billing_metadata_or_job_ids"
            )
            return self.settle_failed_or_ambiguous(
                reservation_id,
                actual_bytes_billed=None,
                reason=reason,
                job_ids=job_ids,
                halt_on_ambiguous=True,
            )
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            self._load_unlocked()
            if reservation_id not in self.active_reservations:
                raise KeyError(f"Unknown active reservation: {reservation_id}")
            active = self.active_reservations.pop(reservation_id)
            charged = int(actual_bytes_billed)
            self.committed_query_bytes += charged
            record = {
                **active,
                "outcome": "succeeded",
                "actual_bytes_billed": charged,
                "charged_bytes": charged,
                "charged_cad": str(bytes_to_cad(charged)),
                "job_ids": sorted(set(str(j) for j in job_ids)),
                "settled_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            }
            self.settled_entries.append(record)
            self._enforce_all_ceilings_unlocked(
                active["run_id"], f"settle_succeeded:{reservation_id}"
            )
            self._persist_unlocked()
            return record

    def settle_rls_redacted(
        self,
        reservation_id: str,
        *,
        job_id: str,
        statement_type: str,
        terminal_state: str,
        owner_audit_checked: bool,
        owner_observed_bytes_billed: int | None,
    ) -> dict[str, Any]:
        """Settle a verified RLS-protected reader query whose provider billing statistics were
        intentionally redacted by BigQuery (per Google Cloud RLS best practices).

        NEVER infers zero bytes: retains the COMPLETE pre-authorized query reservation as
        conservative expenditure exposure and explicitly distinguishes it from confirmed billed bytes.
        """
        if not job_id or not str(job_id).strip():
            raise ValueError("RLS-redacted settlement requires verified terminal job_id")
        if str(terminal_state).upper() != "DONE" or str(statement_type).upper() != "SELECT":
            raise ValueError(
                f"RLS-redacted settlement requires terminal DONE SELECT job "
                f"(got state={terminal_state!r}, statement_type={statement_type!r})"
            )
        if owner_audit_checked is not True:
            raise ValueError(
                "RLS-redacted settlement requires owner-visible job audit inspection first"
            )
        if owner_observed_bytes_billed is not None:
            return self.settle_succeeded(
                reservation_id,
                actual_bytes_billed=int(owner_observed_bytes_billed),
                job_ids=[str(job_id)],
                expected_job_ids=[str(job_id)],
            )
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            self._load_unlocked()
            if reservation_id not in self.active_reservations:
                raise KeyError(f"Unknown active reservation: {reservation_id}")
            active = self.active_reservations.pop(reservation_id)
            if active.get("job_kind") != "reader_query" or active.get("principal") not in (
                "regional_reader",
                "exec_reader",
            ):
                self.active_reservations[reservation_id] = active
                raise ValueError(
                    f"RLS-redacted reservation retention only permitted for authorized reader_query "
                    f"(got job_kind={active.get('job_kind')!r}, principal={active.get('principal')!r})"
                )
            charged = int(active["effective_reserved_bytes"])
            self.committed_query_bytes += charged
            self.rls_redacted_reserved_bytes += charged
            record = {
                **active,
                "outcome": "succeeded_rls_billing_redacted_reservation_retained",
                "billing_attribution": "rls_redacted_conservative_reservation_retained",
                "owner_audit_checked": True,
                "actual_bytes_billed": None,
                "charged_bytes": charged,
                "charged_cad": str(bytes_to_cad(charged)),
                "job_ids": [str(job_id)],
                "settled_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            }
            self.settled_entries.append(record)
            self._enforce_all_ceilings_unlocked(
                active["run_id"], f"settle_rls_redacted:{reservation_id}"
            )
            self._persist_unlocked()
            return record

    def settle_failed_or_ambiguous(
        self,
        reservation_id: str,
        *,
        actual_bytes_billed: int | None,
        reason: str,
        job_ids: list[str] | tuple[str, ...] = (),
        halt_on_ambiguous: bool = True,
    ) -> dict[str, Any]:
        """Record a failed or ambiguous submission; retain full reservation & halt if billing is incomplete."""
        with _exclusive_file_lock(self.lock_path, self.lock_timeout_seconds):
            self._load_unlocked()
            if reservation_id not in self.active_reservations:
                raise KeyError(f"Unknown active reservation: {reservation_id}")
            active = self.active_reservations.pop(reservation_id)
            ambiguous = actual_bytes_billed is None or actual_bytes_billed < 0
            charged = (
                int(active["effective_reserved_bytes"]) if ambiguous else int(actual_bytes_billed)
            )
            self.committed_query_bytes += charged
            self.ambiguous_or_failed_held_bytes += charged
            if ambiguous and halt_on_ambiguous:
                self.ledger_halted = True
                self.halt_reason = f"Ambiguous or incomplete billing retained at full reservation ({reservation_id}: {reason})"
            record = {
                **active,
                "outcome": "ambiguous_full_reservation_retained"
                if ambiguous
                else "failed_provider_billed",
                "reason": reason,
                "actual_bytes_billed": None if ambiguous else int(actual_bytes_billed),
                "charged_bytes": charged,
                "charged_cad": str(bytes_to_cad(charged)),
                "job_ids": sorted(set(str(j) for j in job_ids)),
                "settled_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            }
            self.settled_entries.append(record)
            self._enforce_all_ceilings_unlocked(active["run_id"], f"settle_failed:{reservation_id}")
            self._persist_unlocked()
            return record


def normalize_bigquery_value(value: Any, *, column_name: str | None = None) -> Any:
    """Preserve exact Decimal and ISO-8601 temporal values; reject float in financial metric columns."""
    if value is None:
        return None
    if isinstance(value, float):
        if column_name and column_name.lower() in FINANCIAL_DECIMAL_COLUMNS:
            raise TypeError(f"Refusing lossy float in financial column {column_name!r}: {value!r}")
        return value
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc).isoformat()
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value


def normalize_bigquery_row(row: dict[str, Any]) -> dict[str, Any]:
    return {k: normalize_bigquery_value(v, column_name=k) for k, v in row.items()}


def bigquery_table_schema(table: str) -> list[dict[str, str]]:
    """Return explicit BigQuery column schema matching runtime.TABLES / generator.ATTRIBUTES."""
    all_tables = {**TABLES, **ATTRIBUTES}
    if table not in all_tables:
        raise KeyError(f"Unknown source table: {table}")
    fields = []
    for column_def in all_tables[table].split(","):
        col_name, col_type = column_def.strip().split()
        bq_type = DUCKDB_TO_BQ_TYPE[col_type.lower()]
        fields.append({"name": col_name, "type": bq_type, "mode": "NULLABLE"})
    return fields


def resource_inventory(
    project_id: str, run_id: str, location: str = BIGQUERY_LOCATION_DEFAULT
) -> dict[str, Any]:
    """Deterministic, ownership-labeled ephemeral resource names for a single acceptance run."""
    project_id = validate_project_id(project_id)
    run_id = validate_run_id(run_id)
    prefix = f"rmp_bq_{run_id}"
    sa_prefix = f"rmp-bq-{run_id}"
    return {
        "project": project_id,
        "run_id": run_id,
        "location": location,
        "bucket": f"rmp-bq-{run_id}-stage",
        "datasets": {
            "raw": f"{prefix}_raw",
            "build": f"{prefix}_build",
            "opt": f"{prefix}_opt",
            "full": f"{prefix}_full",
            "publish": f"{prefix}_publish",
            "consumer": f"{prefix}_consumer",
        },
        "authorized_view": {
            "source_dataset": f"{prefix}_publish",
            "source_table": "published_metric_values",
            "consumer_dataset": f"{prefix}_consumer",
            "consumer_view": "v_published_metric_values",
        },
        "service_accounts": {
            "loader": f"{sa_prefix}-loader@{project_id}.iam.gserviceaccount.com",
            "builder": f"{sa_prefix}-builder@{project_id}.iam.gserviceaccount.com",
            "regional_reader": f"{sa_prefix}-north@{project_id}.iam.gserviceaccount.com",
            "exec_reader": f"{sa_prefix}-exec@{project_id}.iam.gserviceaccount.com",
        },
        "custom_telemetry_role": f"projects/{project_id}/roles/rmpBqOwnJobs_{run_id}",
        "labels": {
            "project": "revenue-metrics-platform",
            "run_id": run_id,
            "managed_by": "terraform",
            "ephemeral": "true",
        },
        "retention": {
            "bq_max_time_travel_hours": BQ_MAX_TIME_TRAVEL_HOURS,
            "bq_failsafe_days": BQ_FAILSAFE_DAYS,
            "bq_total_retention_days": int(BQ_TOTAL_RETENTION_DAYS),
            "gcs_soft_delete_retention_seconds": GCS_SOFT_DELETE_RETENTION_SECONDS,
        },
        "regional_rls_value": "North",
    }


def collect_source_hashes(root: Path = ROOT) -> dict[str, str]:
    files: set[Path] = set()
    for pattern in PLAN_SOURCE_PATTERNS:
        files.update(p for p in root.glob(pattern) if p.is_file())
    return {
        p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(files)
    }


def build_plan(
    project_id: str,
    run_id: str,
    *,
    profiles: tuple[str, ...] = ("fixture",),
    location: str = BIGQUERY_LOCATION_DEFAULT,
    max_expenditure_cad: Decimal | None = None,
    ttl_hours: int = 24,
    root: Path = ROOT,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Produce an offline, SHA-256-sealed execution plan. Makes zero cloud calls."""
    if max_expenditure_cad is None:
        max_expenditure_cad = (
            GATE3_MAX_EXPENDITURE_CAD if list(profiles) == ["fixture"] else MAX_EXPENDITURE_CAD
        )
    budget = derive_budget_envelope(Decimal(max_expenditure_cad), profiles)
    issued = (now or datetime.now(timezone.utc)).replace(microsecond=0)
    expires = issued + timedelta(hours=ttl_hours)
    resources = resource_inventory(project_id, run_id, location)
    body = {
        "plan_version": 3,
        "issued_at_utc": issued.isoformat(),
        "expires_at_utc": expires.isoformat(),
        "free_trial_policy": "keep_unupgraded_no_paid_upgrade",
        "gate": "gate_3_fixture_smoke"
        if list(profiles) == ["fixture"]
        else "gate_4_scale_campaign",
        "profiles": list(profiles),
        "models": list(MODELS),
        "expected_dbt_tests_per_build": 30,
        "resources": resources,
        "limits": {
            **budget,
            "job_retries": 0,
            "dbt_threads": 1,
            "table_expiration_hours": 24,
        },
        "required_apis": list(REQUIRED_GCP_APIS),
        "source_sha256": collect_source_hashes(root),
    }
    plan_digest = digest(body)
    return {"plan_sha256": plan_digest, "plan": body}


def verify_plan_for_execution(
    plan_envelope: dict[str, Any],
    approved_sha256: str,
    *,
    root: Path = ROOT,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Fail-closed validation of plan digest, expiration, budget derivation, and unchanged source files."""
    body = plan_envelope["plan"]
    actual_digest = digest(body)
    if actual_digest != plan_envelope.get("plan_sha256"):
        raise ValueError("Plan payload does not match its embedded plan_sha256")
    if actual_digest != approved_sha256.strip().lower():
        raise ValueError("Approved plan digest does not match plan file")
    current = now or datetime.now(timezone.utc)
    expires = datetime.fromisoformat(body["expires_at_utc"])
    if current > expires:
        raise ValueError(f"Plan expired at {body['expires_at_utc']}; generate a fresh plan")
    recomputed = derive_budget_envelope(
        Decimal(body["limits"]["approved_budget_cad"]), body["profiles"]
    )
    if (
        int(body["limits"]["derived_query_bytes_allowance"])
        > recomputed["derived_query_bytes_allowance"]
    ):
        raise ValueError("Plan derived_query_bytes_allowance exceeds approved CAD budget")
    current_hashes = collect_source_hashes(root)
    if current_hashes != body["source_sha256"]:
        diff_added = sorted(set(current_hashes) - set(body["source_sha256"]))
        diff_removed = sorted(set(body["source_sha256"]) - set(current_hashes))
        diff_changed = sorted(
            k
            for k in set(current_hashes) & set(body["source_sha256"])
            if current_hashes[k] != body["source_sha256"][k]
        )
        raise ValueError(
            f"Repository source files changed after plan generation: "
            f"changed={diff_changed}, added={diff_added}, removed={diff_removed}"
        )
    return body


def verify_preflight_binding(
    preflight_report: dict[str, Any],
    plan_envelope: dict[str, Any],
    *,
    max_age_hours: int = 24,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Bind a passing read-only preflight report cryptographically to the approved plan (P0-06)."""
    embedded = preflight_report.get("preflight_sha256")
    body = {k: v for k, v in preflight_report.items() if k != "preflight_sha256"}
    if not embedded or digest(body) != embedded:
        raise PermissionError(
            "Preflight report is missing or failed preflight_sha256 integrity check"
        )
    gcp = body.get("gcp_readonly") or {}
    readiness = gcp.get("readiness") or {}
    if readiness.get("preflight_passed") is not True:
        raise PermissionError(f"Preflight report did not pass: {readiness.get('blockers')}")

    plan = plan_envelope["plan"]
    res = plan["resources"]
    expected_project_hash = hashlib.sha256(res["project"].encode("utf-8")).hexdigest()[:16]
    binding = body.get("binding") or {}
    if binding.get("project_hash") != expected_project_hash:
        raise PermissionError("Preflight report project_hash does not match approved plan project")
    if binding.get("run_id") != res["run_id"]:
        raise PermissionError("Preflight report run_id does not match approved plan run_id")
    if binding.get("location") != res["location"]:
        raise PermissionError("Preflight report location does not match approved plan location")
    bound_plan_sha = binding.get("plan_sha256")
    if not bound_plan_sha or bound_plan_sha != plan_envelope["plan_sha256"]:
        raise PermissionError(
            "Preflight report must be cryptographically bound to approved plan_sha256"
        )

    checked_at = datetime.fromisoformat(body["checked_at_utc"])
    current = now or datetime.now(timezone.utc)
    if current - checked_at > timedelta(hours=max_age_hours):
        raise PermissionError(f"Preflight report expired (older than {max_age_hours}h)")
    return body


def verify_teardown_authorization(
    plan_envelope: dict[str, Any],
    approved_sha256: str,
    run_intent: dict[str, Any],
) -> dict[str, Any]:
    """Verify plan digest integrity AND run-intent campaign binding BEFORE any destructive teardown action."""
    if not isinstance(plan_envelope, dict) or "plan" not in plan_envelope:
        raise PermissionError("Malformed plan envelope for teardown")
    body = plan_envelope["plan"]
    actual_digest = digest(body)
    if actual_digest != plan_envelope.get("plan_sha256"):
        raise PermissionError("Plan payload failed plan_sha256 integrity check before teardown")
    if actual_digest != approved_sha256.strip().lower():
        raise PermissionError("Approved plan digest does not match plan file before teardown")
    if not isinstance(run_intent, dict) or not run_intent:
        raise PermissionError(
            "Teardown requires a valid run-intent.json bound to the approved campaign"
        )

    res = body["resources"]
    expected_project_hash = hashlib.sha256(res["project"].encode("utf-8")).hexdigest()[:16]
    if run_intent.get("plan_sha256") != actual_digest:
        raise PermissionError(
            "run-intent.json plan_sha256 does not match approved plan before teardown"
        )
    if run_intent.get("run_id") != res["run_id"]:
        raise PermissionError("run-intent.json run_id does not match approved plan before teardown")
    if run_intent.get("project_hash") != expected_project_hash:
        raise PermissionError(
            "run-intent.json project_hash does not match approved plan project before teardown"
        )
    allowed_statuses = {"in_progress", "completed", "failed", "interrupted", "halted_budget_breach"}
    if run_intent.get("status") not in allowed_statuses:
        raise PermissionError(
            f"run-intent.json has unrecognized status {run_intent.get('status')!r}"
        )
    return {
        "plan_sha256": actual_digest,
        "run_id": res["run_id"],
        "project_hash": expected_project_hash,
        "run_intent_sha256": digest(run_intent),
    }


def estimate_cost_summary(
    total_bytes_billed: int,
    *,
    approved_budget_cad: Decimal = MAX_EXPENDITURE_CAD,
    bq_peak_logical_gib: Decimal = Decimal("0"),
    gcs_peak_gib: Decimal = Decimal("0"),
    gcs_duration_days: Decimal = Decimal("1"),
    ambiguous_or_failed_bytes: int = 0,
) -> dict[str, Any]:
    """Conservative list-price cost summary accounting for queries, 48h time-travel + 7d fail-safe, and GCS."""
    tib = Decimal(total_bytes_billed) / Decimal(1024**4)
    query_usd = (tib * US_CENTRAL1_ON_DEMAND_USD_PER_TIB).quantize(Decimal("0.000001"))
    bq_storage_usd = (
        (bq_peak_logical_gib * BQ_TOTAL_RETENTION_DAYS / Decimal("30"))
        * US_CENTRAL1_BQ_STORAGE_USD_PER_GIB_MONTH
    ).quantize(Decimal("0.000001"))
    gcs_storage_usd = (
        (gcs_peak_gib * gcs_duration_days / Decimal("30"))
        * US_CENTRAL1_GCS_STORAGE_USD_PER_GIB_MONTH
    ).quantize(Decimal("0.000001"))
    total_usd = (query_usd + bq_storage_usd + gcs_storage_usd).quantize(Decimal("0.000001"))
    total_cad = (total_usd * CONSERVATIVE_CAD_PER_USD).quantize(Decimal("0.0001"))
    return {
        "total_bytes_billed": total_bytes_billed,
        "ambiguous_or_failed_bytes_included": ambiguous_or_failed_bytes,
        "list_price_query_usd": str(query_usd),
        "list_price_bq_storage_with_9d_retention_usd": str(bq_storage_usd),
        "list_price_gcs_storage_usd": str(gcs_storage_usd),
        "list_price_total_usd": str(total_usd),
        "conservative_total_cad_at_1_45": str(total_cad),
        "approved_budget_cad": str(Decimal(approved_budget_cad).quantize(Decimal("0.01"))),
        "within_cad_ceiling": total_cad <= Decimal(approved_budget_cad),
        "retention_accounting": {
            "bq_max_time_travel_hours": BQ_MAX_TIME_TRAVEL_HOURS,
            "bq_failsafe_days": BQ_FAILSAFE_DAYS,
            "bq_total_retention_days": int(BQ_TOTAL_RETENTION_DAYS),
            "gcs_soft_delete_retention_seconds": GCS_SOFT_DELETE_RETENTION_SECONDS,
        },
        "billing_disclaimer": (
            "Conservative list-price calculation before Always Free allowances (1 TiB/mo query, "
            "10 GiB BQ storage, 5 GiB GCS). Accounts for 48h time-travel + 7d fail-safe retention "
            "and 0s GCS soft-delete. Not an invoice or final billing clearance."
        ),
    }


def redact_record(
    value: Any,
    *,
    project_id: str,
    redacted_emails: tuple[str, ...] = (),
) -> Any:
    """Consistently redact project IDs and principal emails while preserving job IDs and hashes."""
    if isinstance(value, dict):
        return {
            k: redact_record(v, project_id=project_id, redacted_emails=redacted_emails)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [
            redact_record(item, project_id=project_id, redacted_emails=redacted_emails)
            for item in value
        ]
    if isinstance(value, str):
        out = value
        for email in redacted_emails:
            if email:
                out = out.replace(email, "<redacted-principal>")
        if project_id:
            out = out.replace(project_id, "<execution-project>")
        return out
    return value


def verify_preserved_repository_files(
    root: Path = ROOT, *, allow_verify_in_progress: bool = False
) -> dict[str, Any]:
    """Verify byte-for-byte preservation of archived performance, Snowflake, and core files."""
    checked = 0
    preserved_doc = json.loads(
        (root / "docs/evidence/performance/preserved-files.json").read_text(encoding="utf-8")
    )
    for rel, expected in preserved_doc["files"].items():
        raw_bytes = (root / rel).read_bytes()
        actual = hashlib.sha256(raw_bytes).hexdigest()
        if actual != expected:
            if allow_verify_in_progress and rel == "docs/evidence/verification.json":
                try:
                    if json.loads(raw_bytes.decode("utf-8")) == {
                        "local_execution": "checks_in_progress"
                    }:
                        checked += 1
                        continue
                except Exception:
                    pass
            raise AssertionError(f"Preserved baseline file modified: {rel}")
        checked += 1

    sf_doc = json.loads(
        (root / "docs/evidence/snowflake/fixture/verification.json").read_text(encoding="utf-8")
    )
    for rel, expected in sf_doc["implementation_sha256"].items():
        actual = hashlib.sha256((root / rel).read_bytes()).hexdigest()
        if actual != expected:
            raise AssertionError(f"Preserved Snowflake file modified: {rel}")
        checked += 1

    for profile in ("enterprise", "stress"):
        proto_path = root / "docs/evidence/performance" / profile / "execution-protocol.json"
        if not proto_path.exists():
            continue
        proto = json.loads(proto_path.read_text(encoding="utf-8"))
        for rel, expected in proto["source_sha256"].items():
            actual = hashlib.sha256((root / rel).read_bytes()).hexdigest()
            if actual != expected:
                raise AssertionError(f"Preserved {profile} source file modified: {rel}")
            checked += 1

    return {
        "preserved_checks_passed": checked,
        "status": "passed",
    }
