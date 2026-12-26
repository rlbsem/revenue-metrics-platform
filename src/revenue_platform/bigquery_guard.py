"""Billable BigQuery job-submission boundary guard for Python SDK calls, dbt builds, and SDK retries.

Intercepts the actual BigQuery SDK submission calls (`Client.query`, `Client.query_and_wait`,
`Client.create_job`, and `QueryJob.result`) so that:
1. Every individual billable query job (including job #56+ in a dbt build and any attempted retry)
   must acquire an atomic pre-submission reservation from the ONE authoritative campaign ledger
   BEFORE submission.
2. SDK automatic retries (`retry=None`, `job_retry=None`) are forcibly disabled at the submission
   boundary so retries can never silently submit unreserved billable jobs.
3. Any individual run, Gate 3, cumulative campaign, or per-phase job-cap breach immediately halts
   the authoritative campaign ledger (`ledger_halted = True`) and raises `BudgetExceededError`
   before the offending job can be submitted.
4. Every submitted job is bound to its exact phase, reservation_id, principal, and billed bytes in a
   phase guard manifest for downstream evidence reconciliation.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import os
from pathlib import Path
from typing import Any

from revenue_platform.bigquery_controls import (
    BudgetExceededError,
    ExpenditureLedger,
    authoritative_campaign_ledger_path,
    validate_project_id,
    validate_run_id,
)
from revenue_platform.runtime import canonical

DEFAULT_DBT_PHASE_MAX_JOBS = 55


class BigQuerySubmissionGuard:
    """Enforces pre-submission reservations, cap checks, and retry blocking at the SDK boundary."""

    def __init__(
        self,
        ledger: ExpenditureLedger,
        *,
        run_id: str,
        phase: str,
        principal: str,
        per_query_cap_bytes: int,
        max_jobs: int | None = None,
        job_kind: str = "guarded_query",
    ):
        if per_query_cap_bytes <= 0:
            raise ValueError("per_query_cap_bytes must be positive")
        if max_jobs is not None and max_jobs <= 0:
            raise ValueError("max_jobs must be positive when supplied")
        self.ledger = ledger
        self.run_id = validate_run_id(run_id)
        self.phase = phase
        self.principal = principal
        self.per_query_cap_bytes = int(per_query_cap_bytes)
        self.max_jobs = max_jobs
        self.job_kind = job_kind
        self.submitted_count = 0
        self.halted = False
        self.halt_reason: str | None = None
        self.reservation_ids: list[str] = []
        self.submitted_job_ids: list[str] = []
        self.job_records: list[dict[str, Any]] = []

    def _halt(self, reason: str) -> None:
        self.halted = True
        self.halt_reason = reason
        self.ledger.halt(reason)

    def _effective_reservation_bytes(self, job_config: Any) -> int:
        if job_config is None:
            return self.per_query_cap_bytes
        if isinstance(job_config, dict):
            query_cfg = job_config.get("query") or {}
            raw_cap = query_cfg.get("maximumBytesBilled")
        else:
            raw_cap = getattr(job_config, "maximum_bytes_billed", None)
        if raw_cap is None or int(raw_cap) <= 0:
            if isinstance(job_config, dict):
                job_config.setdefault("query", {})["maximumBytesBilled"] = str(
                    self.per_query_cap_bytes
                )
            else:
                setattr(job_config, "maximum_bytes_billed", self.per_query_cap_bytes)
            return self.per_query_cap_bytes
        cap_int = int(raw_cap)
        if cap_int > self.per_query_cap_bytes:
            reason = (
                f"Billable job in {self.phase} requested maximum_bytes_billed={cap_int} "
                f"> approved per_query_cap_bytes={self.per_query_cap_bytes}"
            )
            self._halt(reason)
            raise BudgetExceededError(reason)
        return cap_int

    def _reserve_next_job(self, job_config: Any) -> tuple[str, int]:
        if self.halted:
            raise BudgetExceededError(
                f"Submission guard halted for {self.phase}: {self.halt_reason}"
            )
        if self.max_jobs is not None and self.submitted_count >= self.max_jobs:
            reason = (
                f"Phase job limit exceeded in {self.phase}: attempted job #{self.submitted_count + 1} "
                f"> max_jobs={self.max_jobs}"
            )
            self._halt(reason)
            raise BudgetExceededError(reason)
        reserve_bytes = self._effective_reservation_bytes(job_config)
        seq = self.submitted_count + 1
        res_id = f"{self.phase}_job_{seq:04d}"
        try:
            self.ledger.reserve(
                res_id,
                run_id=self.run_id,
                phase=self.phase,
                principal=self.principal,
                job_kind=self.job_kind,
                reserved_bytes=reserve_bytes,
                halt_on_breach=True,
            )
        except BudgetExceededError as exc:
            self.halted = True
            self.halt_reason = str(exc)
            raise
        self.submitted_count = seq
        self.reservation_ids.append(res_id)
        return res_id, reserve_bytes

    def _settle_job(self, res_id: str, job: Any, *, error: BaseException | None = None) -> None:
        job_id = str(getattr(job, "job_id", "") or "")
        raw_billed = getattr(job, "total_bytes_billed", None) if job is not None else None
        billed = int(raw_billed) if raw_billed is not None else None
        if job_id and job_id not in self.submitted_job_ids:
            self.submitted_job_ids.append(job_id)

        if error is None:
            rec = self.ledger.settle_succeeded(
                res_id,
                actual_bytes_billed=billed,
                job_ids=[job_id] if job_id else [],
                expected_job_ids=[job_id] if job_id else None,
            )
            if self.ledger.snapshot()["ledger_halted"]:
                self.halted = True
                self.halt_reason = self.ledger.snapshot().get("halt_reason")
        else:
            rec = self.ledger.settle_failed_or_ambiguous(
                res_id,
                actual_bytes_billed=billed,
                reason=f"{type(error).__name__}: {error}",
                job_ids=[job_id] if job_id else (),
                halt_on_ambiguous=True,
            )
            if self.ledger.snapshot()["ledger_halted"]:
                self.halted = True
                self.halt_reason = self.ledger.snapshot().get("halt_reason")
        self.job_records.append(
            {
                "reservation_id": res_id,
                "job_id": job_id or None,
                "phase": self.phase,
                "principal": self.principal,
                "actual_bytes_billed": billed,
                "outcome": rec["outcome"],
            }
        )

    def wrap_query_call(self, orig_query, client, *args, **kwargs):
        """Guarded replacement for `google.cloud.bigquery.Client.query`."""
        job_config = kwargs.get("job_config")
        if job_config is None and len(args) >= 2:
            job_config = args[1]
        if job_config is not None and getattr(job_config, "dry_run", False):
            # Dry runs are non-billable, but disable retries and still enforce halt state.
            if self.halted or self.ledger.snapshot()["ledger_halted"]:
                raise BudgetExceededError(f"Submission guard halted: {self.halt_reason}")
            kwargs["retry"] = None
            kwargs["job_retry"] = None
            return orig_query(client, *args, **kwargs)

        res_id, _ = self._reserve_next_job(job_config)
        # Forcibly disable SDK retries at the billable submission boundary.
        kwargs["retry"] = None
        kwargs["job_retry"] = None
        job = None
        try:
            job = orig_query(client, *args, **kwargs)
        except BaseException as exc:
            self._settle_job(res_id, job, error=exc)
            raise

        job_id = str(getattr(job, "job_id", "") or "")
        if job_id and job_id not in self.submitted_job_ids:
            self.submitted_job_ids.append(job_id)

        settled = {"done": False}
        orig_result = job.result

        def _guarded_result(*r_args, **r_kwargs):
            r_kwargs["retry"] = None
            try:
                out = orig_result(*r_args, **r_kwargs)
            except BaseException as exc:
                if not settled["done"]:
                    settled["done"] = True
                    self._settle_job(res_id, job, error=exc)
                raise
            if not settled["done"]:
                settled["done"] = True
                self._settle_job(res_id, job, error=None)
            return out

        job.result = _guarded_result
        return job

    def wrap_query_and_wait_call(self, orig_query_and_wait, client, *args, **kwargs):
        """Guarded replacement for `google.cloud.bigquery.Client.query_and_wait`."""
        job_config = kwargs.get("job_config")
        res_id, _ = self._reserve_next_job(job_config)
        kwargs["retry"] = None
        kwargs["job_retry"] = None
        try:
            iterator = orig_query_and_wait(client, *args, **kwargs)
        except BaseException as exc:
            self._settle_job(res_id, None, error=exc)
            raise
        job = getattr(iterator, "_job", None)
        self._settle_job(res_id, job, error=None)
        return iterator

    def wrap_create_job_call(self, orig_create_job, client, job_config, *args, **kwargs):
        """Guarded replacement for `google.cloud.bigquery.Client.create_job`."""
        is_query = isinstance(job_config, dict) and "query" in job_config
        if not is_query:
            kwargs["retry"] = None
            return orig_create_job(client, job_config, *args, **kwargs)
        res_id, _ = self._reserve_next_job(job_config)
        kwargs["retry"] = None
        job = None
        try:
            job = orig_create_job(client, job_config, *args, **kwargs)
        except BaseException as exc:
            self._settle_job(res_id, job, error=exc)
            raise
        settled = {"done": False}
        orig_result = job.result

        def _guarded_result(*r_args, **r_kwargs):
            r_kwargs["retry"] = None
            try:
                out = orig_result(*r_args, **r_kwargs)
            except BaseException as exc:
                if not settled["done"]:
                    settled["done"] = True
                    self._settle_job(res_id, job, error=exc)
                raise
            if not settled["done"]:
                settled["done"] = True
                self._settle_job(res_id, job, error=None)
            return out

        job.result = _guarded_result
        return job

    def finalize_unsettled(self, reason: str = "unsettled_job_at_phase_exit") -> None:
        """Fail closed on any reservation that was submitted without completing `.result()`."""
        active = set(self.ledger.snapshot()["active_reservations"])
        for res_id in self.reservation_ids:
            if res_id in active:
                self.ledger.settle_failed_or_ambiguous(
                    res_id,
                    actual_bytes_billed=None,
                    reason=reason,
                    halt_on_ambiguous=True,
                )
                self.halted = True
                self.halt_reason = self.ledger.snapshot().get("halt_reason")

    def manifest(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "phase": self.phase,
            "principal": self.principal,
            "per_query_cap_bytes": self.per_query_cap_bytes,
            "max_jobs": self.max_jobs,
            "submitted_count": self.submitted_count,
            "reservation_ids": list(self.reservation_ids),
            "submitted_job_ids": sorted(set(self.submitted_job_ids)),
            "job_records": list(self.job_records),
            "halted": self.halted,
            "halt_reason": self.halt_reason,
            "recorded_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        }

    @contextmanager
    def install(self, client_cls: type | None = None):
        """Install submission boundary hooks on `google.cloud.bigquery.Client` (or a mock client class)."""
        if client_cls is None:
            from google.cloud.bigquery import Client as client_cls  # type: ignore[no-redef]
        orig_query = client_cls.query
        orig_query_and_wait = getattr(client_cls, "query_and_wait", None)
        orig_create_job = getattr(client_cls, "create_job", None)
        guard = self

        def _query(self_client, *args, **kwargs):
            return guard.wrap_query_call(orig_query, self_client, *args, **kwargs)

        def _query_and_wait(self_client, *args, **kwargs):
            return guard.wrap_query_and_wait_call(orig_query_and_wait, self_client, *args, **kwargs)

        def _create_job(self_client, job_config, *args, **kwargs):
            return guard.wrap_create_job_call(
                orig_create_job, self_client, job_config, *args, **kwargs
            )

        client_cls.query = _query
        if orig_query_and_wait is not None:
            client_cls.query_and_wait = _query_and_wait
        if orig_create_job is not None:
            client_cls.create_job = _create_job
        try:
            yield self
        finally:
            client_cls.query = orig_query
            if orig_query_and_wait is not None:
                client_cls.query_and_wait = orig_query_and_wait
            if orig_create_job is not None:
                client_cls.create_job = orig_create_job
            self.finalize_unsettled()


def main(argv: list[str] | None = None) -> int:
    """Guarded dbt runner CLI bound strictly to the ONE authoritative campaign ledger."""
    parser = argparse.ArgumentParser(description="Execute dbt inside BigQuerySubmissionGuard.")
    parser.add_argument("--project", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--phase", required=True)
    parser.add_argument("--principal", default="builder")
    parser.add_argument("--per-query-cap-bytes", type=int, required=True)
    parser.add_argument("--max-jobs", type=int, default=DEFAULT_DBT_PHASE_MAX_JOBS)
    parser.add_argument("--manifest-out", required=True)
    parser.add_argument("dbt_args", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)

    dbt_args = list(args.dbt_args)
    if dbt_args and dbt_args[0] == "--":
        dbt_args = dbt_args[1:]
    if not dbt_args:
        raise ValueError("No dbt CLI arguments supplied after '--'")

    project = validate_project_id(args.project)
    ledger_path = authoritative_campaign_ledger_path(project)
    ledger = ExpenditureLedger(ledger_path, project_id=project)
    guard = BigQuerySubmissionGuard(
        ledger,
        run_id=args.run_id,
        phase=args.phase,
        principal=args.principal,
        per_query_cap_bytes=args.per_query_cap_bytes,
        max_jobs=args.max_jobs,
        job_kind="dbt_query",
    )

    from dbt.cli.main import dbtRunner

    manifest_path = Path(args.manifest_out)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    exit_code = 1
    try:
        with guard.install():
            res = dbtRunner().invoke(dbt_args)
            exit_code = 0 if (res.success and not guard.halted) else 1
    finally:
        tmp = manifest_path.with_suffix(".tmp")
        tmp.write_text(canonical(guard.manifest()), encoding="utf-8")
        os.replace(tmp, manifest_path)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
