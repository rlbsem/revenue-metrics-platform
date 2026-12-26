"""Offline unit tests for BigQuery planning, authoritative campaign ledger, submission guard, preflight/teardown binding, and preservation."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from revenue_platform.bigquery_controls import (
    BudgetExceededError,
    ExpenditureLedger,
    GATE3_MAX_EXPENDITURE_CAD,
    MAX_EXPENDITURE_CAD,
    authoritative_campaign_ledger_path,
    bigquery_table_schema,
    build_plan,
    default_campaign_ledger_path,
    derive_budget_envelope,
    estimate_cost_summary,
    normalize_bigquery_row,
    normalize_bigquery_value,
    redact_record,
    resource_inventory,
    validate_project_id,
    validate_run_id,
    verify_plan_for_execution,
    verify_preflight_binding,
    verify_preserved_repository_files,
    verify_teardown_authorization,
)
from revenue_platform.bigquery_guard import BigQuerySubmissionGuard, main as guard_cli
from revenue_platform.generator import ATTRIBUTES
from revenue_platform.runtime import TABLES

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from preflight_bigquery import (  # noqa: E402
    build_sealed_preflight_report,
    evaluate_collision_results,
    evaluate_preflight_readiness,
)
from verify_bigquery import main as verify_bigquery_cli  # noqa: E402


def test_identifier_validation():
    assert validate_project_id("rmp-trial-2026") == "rmp-trial-2026"
    assert validate_run_id("run26a1") == "run26a1"
    with pytest.raises(ValueError):
        validate_project_id("BAD_PROJECT")
    with pytest.raises(ValueError):
        validate_run_id("bad-run-id!")


def test_bigquery_schemas_cover_all_core_and_attribute_tables():
    for table in (*TABLES, *ATTRIBUTES):
        fields = bigquery_table_schema(table)
        expected_cols = [c.strip().split()[0] for c in {**TABLES, **ATTRIBUTES}[table].split(",")]
        assert [f["name"] for f in fields] == expected_cols
        assert all(f["type"] in ("STRING", "DATE", "INT64") for f in fields)


def test_resource_inventory_has_6_datasets_authorized_view_and_zero_keys():
    inv = resource_inventory("rmp-trial-2026", "ab12cd")
    assert inv["bucket"] == "rmp-bq-ab12cd-stage"
    assert set(inv["datasets"]) == {"raw", "build", "opt", "full", "publish", "consumer"}
    assert all(ds.startswith("rmp_bq_ab12cd_") for ds in inv["datasets"].values())
    assert inv["authorized_view"]["source_dataset"] == "rmp_bq_ab12cd_publish"
    assert inv["authorized_view"]["consumer_dataset"] == "rmp_bq_ab12cd_consumer"
    assert inv["custom_telemetry_role"] == "projects/rmp-trial-2026/roles/rmpBqOwnJobs_ab12cd"
    assert len(inv["service_accounts"]) == 4
    assert len(set(inv["service_accounts"].values())) == 4
    assert inv["retention"]["bq_max_time_travel_hours"] == 48
    assert inv["retention"]["gcs_soft_delete_retention_seconds"] == 0
    assert inv["regional_rls_value"] == "North"


def test_derived_budget_enforces_gate3_cad1_cumulative_cad15_and_rejects_duplicates():
    g3 = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))
    assert Decimal(g3["approved_budget_cad"]) == Decimal("1.00")
    assert Decimal(g3["non_query_reserve_cad"]) == Decimal("0.10")
    assert 95 * 1024**3 < g3["derived_query_bytes_allowance"] < 110 * 1024**3
    assert g3["per_query_max_bytes_billed"]["fixture"] == 100_000_000

    g4 = derive_budget_envelope(MAX_EXPENDITURE_CAD, ("fixture", "enterprise", "stress"))
    assert Decimal(g4["approved_budget_cad"]) == Decimal("15.00")
    assert Decimal(g4["non_query_reserve_cad"]) == Decimal("1.60")
    assert g4["derived_query_bytes_allowance"] > 1024**4

    with pytest.raises(ValueError, match="Duplicate profile selection"):
        derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture", "fixture"))
    with pytest.raises(ValueError, match="Duplicate profile selection"):
        derive_budget_envelope(MAX_EXPENDITURE_CAD, ("fixture", "enterprise", "fixture"))

    with pytest.raises(ValueError, match="Gate 3 ceiling"):
        derive_budget_envelope(Decimal("1.01"), ("fixture",))
    with pytest.raises(ValueError):
        derive_budget_envelope(MAX_EXPENDITURE_CAD + Decimal("0.01"), ("fixture", "enterprise"))
    with pytest.raises(ValueError, match="cannot bound non-query reserve"):
        derive_budget_envelope(Decimal("0.10"), ("fixture",))


def test_expenditure_ledger_pre_submission_reservation_concurrency_and_persistence(tmp_path):
    ledger_path = tmp_path / "campaign-ledger.json"
    env = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))
    allowance = int(env["derived_query_bytes_allowance"])
    ledger = ExpenditureLedger(ledger_path, project_id="rmp-trial-2026")
    ledger.register_run(
        run_id="ab12cd",
        plan_sha256="a" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal(env["non_query_reserve_cad"]),
        derived_query_bytes_allowance=allowance,
    )

    ledger.reserve_dbt_phase(
        "dbt_init",
        run_id="ab12cd",
        phase="init",
        principal="builder",
        expected_max_jobs=55,
        per_query_cap_bytes=100_000_000,
        threads=1,
    )
    assert ledger.snapshot()["active_reserved_bytes"] == 5_500_000_000

    with pytest.raises(BudgetExceededError, match="Run budget exceeded"):
        ledger.reserve(
            "huge_concurrent",
            run_id="ab12cd",
            phase="x",
            principal="builder",
            job_kind="query",
            reserved_bytes=allowance // 2,
            concurrency=3,
        )

    ledger.settle_succeeded(
        "dbt_init",
        actual_bytes_billed=600_000_000,
        job_ids=["j1", "j2"],
        expected_job_ids=["j1", "j2"],
    )
    snap = ledger.snapshot()
    assert snap["committed_query_bytes"] == 600_000_000
    assert snap["active_reserved_bytes"] == 0

    ledger.reserve(
        "reader_q",
        run_id="ab12cd",
        phase="rbac",
        principal="regional_reader",
        job_kind="reader_query",
        reserved_bytes=100_000_000,
    )
    ledger.settle_succeeded(
        "reader_q", actual_bytes_billed=10_485_760, job_ids=["j3"], expected_job_ids=["j3"]
    )
    ledger.reserve(
        "neg_probe",
        run_id="ab12cd",
        phase="neg",
        principal="regional_reader",
        job_kind="negative_auth_probe",
        reserved_bytes=100_000_000,
    )
    ledger.settle_failed_or_ambiguous(
        "neg_probe", actual_bytes_billed=0, reason="Forbidden", halt_on_ambiguous=False
    )

    reloaded = ExpenditureLedger(ledger_path, project_id="rmp-trial-2026")
    rsnap = reloaded.snapshot()
    assert rsnap["committed_query_bytes"] == 610_485_760
    assert len(rsnap["settled_entries"]) == 3
    assert rsnap["within_budget"] is True


def test_expenditure_ledger_fails_closed_on_ambiguous_billing_or_missing_dbt_jobs(tmp_path):
    ledger1 = ExpenditureLedger(tmp_path / "ledger1.json", project_id="rmp-trial-2026")
    ledger1.register_run(
        run_id="run001",
        plan_sha256="b" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=10_000_000_000,
    )
    ledger1.reserve(
        "ambig_1",
        run_id="run001",
        phase="p",
        principal="builder",
        job_kind="query",
        reserved_bytes=500_000_000,
    )
    rec = ledger1.settle_succeeded("ambig_1", actual_bytes_billed=None, job_ids=["j-unknown"])
    assert rec["outcome"] == "ambiguous_full_reservation_retained"
    snap1 = ledger1.snapshot()
    assert snap1["committed_query_bytes"] == 500_000_000
    assert snap1["ambiguous_or_failed_held_bytes"] == 500_000_000
    assert snap1["ledger_halted"] is True

    with pytest.raises(BudgetExceededError, match="halted"):
        ledger1.reserve(
            "after_halt",
            run_id="run001",
            phase="p",
            principal="builder",
            job_kind="query",
            reserved_bytes=10_000_000,
        )

    ledger2 = ExpenditureLedger(tmp_path / "ledger2.json", project_id="rmp-trial-2026")
    ledger2.register_run(
        run_id="run002",
        plan_sha256="c" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=10_000_000_000,
    )
    ledger2.reserve_dbt_phase(
        "dbt_arm_a",
        run_id="run002",
        phase="arm_a",
        principal="builder",
        expected_max_jobs=10,
        per_query_cap_bytes=100_000_000,
    )
    rec2 = ledger2.settle_succeeded(
        "dbt_arm_a",
        actual_bytes_billed=20_000_000,
        job_ids=["j1"],
        expected_job_ids=["j1", "j2"],
    )
    assert rec2["outcome"] == "ambiguous_full_reservation_retained"
    assert "incomplete_job_reconciliation_missing:1" in rec2["reason"]
    snap2 = ledger2.snapshot()
    assert snap2["committed_query_bytes"] == 1_000_000_000
    assert snap2["ledger_halted"] is True


def test_p0_01_shared_campaign_ledger_enforces_gate3_and_cumulative_across_runs(tmp_path):
    shared_path = default_campaign_ledger_path("rmp-trial-2026", state_root=tmp_path / "state")
    assert shared_path == authoritative_campaign_ledger_path(
        "rmp-trial-2026", state_root=tmp_path / "state"
    )

    g3_env = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))
    l1 = ExpenditureLedger(shared_path, project_id="rmp-trial-2026")
    l1.register_run(
        run_id="g3run1",
        plan_sha256="1" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal(g3_env["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(g3_env["derived_query_bytes_allowance"]),
    )
    l1.reserve(
        "q1",
        run_id="g3run1",
        phase="p1",
        principal="builder",
        job_kind="query",
        reserved_bytes=70 * 1024**3,
    )
    l1.settle_succeeded(
        "q1", actual_bytes_billed=70 * 1024**3, job_ids=["j-g3-1"], expected_job_ids=["j-g3-1"]
    )

    l2 = ExpenditureLedger(shared_path, project_id="rmp-trial-2026")
    l2.register_run(
        run_id="g3run2",
        plan_sha256="2" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal(g3_env["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(g3_env["derived_query_bytes_allowance"]),
    )
    with pytest.raises(BudgetExceededError, match="Cumulative Gate 3 ceiling exceeded"):
        l2.reserve(
            "q2",
            run_id="g3run2",
            phase="p1",
            principal="builder",
            job_kind="query",
            reserved_bytes=30 * 1024**3,
        )

    g4_env = derive_budget_envelope(MAX_EXPENDITURE_CAD, ("enterprise", "stress"))
    l3 = ExpenditureLedger(shared_path, project_id="rmp-trial-2026")
    l3.register_run(
        run_id="g4run1",
        plan_sha256="3" * 64,
        gate="gate_4_scale_campaign",
        approved_budget_cad=MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal(g4_env["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(g4_env["derived_query_bytes_allowance"]),
    )
    with pytest.raises(BudgetExceededError, match="Cumulative campaign ceiling exceeded"):
        l3.reserve(
            "g4_over",
            run_id="g4run1",
            phase="stress",
            principal="builder",
            job_kind="query",
            reserved_bytes=int(Decimal("1.43") * Decimal(1024**4)),
        )

    with pytest.raises(ValueError, match="different GCP project"):
        ExpenditureLedger(shared_path, project_id="other-project-99")


def test_p0_01_non_query_charge_limits_and_concurrent_lock_safety(tmp_path):
    ledger_path = tmp_path / "concurrent-ledger.json"
    g3_env = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))
    allowance = int(g3_env["derived_query_bytes_allowance"])

    ledger = ExpenditureLedger(ledger_path, project_id="rmp-trial-2026")
    ledger.register_run(
        run_id="conc01",
        plan_sha256="4" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=allowance,
    )

    def _attempt(idx: int) -> str:
        handle = ExpenditureLedger(ledger_path, project_id="rmp-trial-2026")
        try:
            handle.reserve(
                f"race_{idx}",
                run_id="conc01",
                phase="race",
                principal="builder",
                job_kind="query",
                reserved_bytes=int(allowance * 0.60),
            )
            return "ok"
        except BudgetExceededError:
            return "blocked"

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = sorted(pool.map(_attempt, (1, 2)))
    assert outcomes == ["blocked", "ok"]

    ledger.record_non_query_charge(
        run_id="conc01", category="gcs_staging", charge_cad=Decimal("0.04"), detail="ok"
    )
    with pytest.raises(BudgetExceededError, match="Non-query expenditure"):
        ledger.record_non_query_charge(
            run_id="conc01", category="bq_storage", charge_cad=Decimal("0.07"), detail="over"
        )
    assert ledger.snapshot()["ledger_halted"] is True


def test_blocker1_no_alternative_ledger_flag_on_authorized_clis(tmp_path):
    """Blocker 1 regression: neither verify_bigquery.py execute nor bigquery_guard accepts --ledger overrides."""
    with pytest.raises(SystemExit) as exc1:
        verify_bigquery_cli(
            [
                "execute",
                "--plan",
                str(tmp_path / "p.json"),
                "--approved-sha256",
                "a" * 64,
                "--preflight-report",
                str(tmp_path / "pf.json"),
                "--output",
                str(tmp_path / "out"),
                "--ledger",
                str(tmp_path / "rogue-ledger.json"),
            ]
        )
    assert exc1.value.code == 2

    with pytest.raises(SystemExit) as exc2:
        guard_cli(
            [
                "--project",
                "rmp-trial-2026",
                "--run-id",
                "ab12cd",
                "--phase",
                "fixture_arm_a_initial",
                "--per-query-cap-bytes",
                "100000000",
                "--manifest-out",
                str(tmp_path / "m.json"),
                "--ledger",
                str(tmp_path / "rogue-ledger.json"),
                "--",
                "build",
            ]
        )
    assert exc2.value.code == 2


def test_blocker1_submission_guard_blocks_56th_job_and_disables_sdk_retries(tmp_path):
    """Blocker 1 regression: enforce per-job reservations at the actual BigQuery SDK boundary,
    disable SDK retries, and reproduce & reject the demonstrated 56th-job budget breach."""

    class _FakeJob:
        def __init__(self, job_id: str, billed: int | None):
            self.job_id = job_id
            self.total_bytes_billed = billed
            self.result_retries_seen = []

        def result(self, *args, **kwargs):
            self.result_retries_seen.append(kwargs.get("retry", "UNSET"))
            return [("ok",)]

    class _FakeBQClient:
        submitted_calls: list[dict] = []

        def query(
            self,
            query,
            job_config=None,
            retry="DEFAULT_RETRY",
            job_retry="DEFAULT_JOB_RETRY",
            **kwargs,
        ):
            idx = len(self.submitted_calls) + 1
            self.submitted_calls.append(
                {
                    "idx": idx,
                    "retry": retry,
                    "job_retry": job_retry,
                    "max_bytes": getattr(job_config, "maximum_bytes_billed", None),
                }
            )
            return _FakeJob(f"bq-job-{idx:03d}", billed=10_485_760)

    # Scenario A: 55 jobs succeed under max_jobs=55; the 56th job is rejected BEFORE reaching BigQuery and halts ledger.
    _FakeBQClient.submitted_calls = []
    ledger_a = ExpenditureLedger(tmp_path / "ledger_56_cap.json", project_id="rmp-trial-2026")
    g3_env = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))
    ledger_a.register_run(
        run_id="run56a",
        plan_sha256="a" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal(g3_env["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(g3_env["derived_query_bytes_allowance"]),
    )
    guard_a = BigQuerySubmissionGuard(
        ledger_a,
        run_id="run56a",
        phase="fixture_arm_a_initial",
        principal="builder",
        per_query_cap_bytes=100_000_000,
        max_jobs=55,
    )
    client = _FakeBQClient()
    with guard_a.install(_FakeBQClient):
        for i in range(55):
            cfg = SimpleNamespace(maximum_bytes_billed=100_000_000, dry_run=False)
            job = client.query(
                f"SELECT {i}", job_config=cfg, retry="SDK_RETRY", job_retry="SDK_JOB_RETRY"
            )
            assert list(job.result(retry="SDK_RESULT_RETRY")) == [("ok",)]
            assert job.result_retries_seen == [None]

        # 56th job MUST fail closed before submission and halt the campaign ledger.
        with pytest.raises(BudgetExceededError, match="attempted job #56 > max_jobs=55"):
            client.query(
                "SELECT 56",
                job_config=SimpleNamespace(maximum_bytes_billed=100_000_000, dry_run=False),
            )

    assert len(_FakeBQClient.submitted_calls) == 55
    assert all(c["retry"] is None and c["job_retry"] is None for c in _FakeBQClient.submitted_calls)
    assert guard_a.halted is True
    assert ledger_a.snapshot()["ledger_halted"] is True
    assert len(guard_a.manifest()["reservation_ids"]) == 55

    # Scenario B: Pure budget-based 56th-job breach (55 jobs exhaust CAD allowance; 56th blocked before SDK call).
    _FakeBQClient.submitted_calls = []
    per_job_bytes = 1_900_000_000  # 55 * 1.9 GB = 104.5 GB (~CA$0.86); 56th pushes > CA$0.90 query budget (~109.2 GB)!
    # Make each job bill its full 1.9 GB so after 55 jobs only ~4.7 GB (< 1.9 GB? Let's make 55 * 1.97 GB = 108.35 GB).
    per_job_bytes = 1_970_000_000

    class _HeavyFakeBQClient:
        submitted = 0

        def query(self, query, job_config=None, retry="DEFAULT", job_retry="DEFAULT", **kwargs):
            _HeavyFakeBQClient.submitted += 1
            return _FakeJob(f"heavy-{_HeavyFakeBQClient.submitted:03d}", billed=per_job_bytes)

    ledger_b = ExpenditureLedger(tmp_path / "ledger_56_budget.json", project_id="rmp-trial-2026")
    ledger_b.register_run(
        run_id="run56b",
        plan_sha256="b" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal(g3_env["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(g3_env["derived_query_bytes_allowance"]),
    )
    guard_b = BigQuerySubmissionGuard(
        ledger_b,
        run_id="run56b",
        phase="fixture_arm_b_initial",
        principal="builder",
        per_query_cap_bytes=per_job_bytes,
        max_jobs=None,
    )
    hclient = _HeavyFakeBQClient()
    with guard_b.install(_HeavyFakeBQClient):
        for i in range(55):
            j = hclient.query(
                f"SELECT {i}",
                job_config=SimpleNamespace(maximum_bytes_billed=per_job_bytes, dry_run=False),
            )
            j.result()
        with pytest.raises(BudgetExceededError, match="Run budget exceeded"):
            hclient.query(
                "SELECT 56",
                job_config=SimpleNamespace(maximum_bytes_billed=per_job_bytes, dry_run=False),
            )
    assert _HeavyFakeBQClient.submitted == 55
    assert guard_b.halted is True
    assert ledger_b.snapshot()["ledger_halted"] is True


def test_blocker1_halts_on_individual_gate3_and_cumulative_breaches(tmp_path):
    """Blocker 1 regression: halt execution & campaign ledger on ANY individual, Gate 3, or cumulative breach."""
    g3_env = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))

    # 1. Individual run breach during settle_succeeded halts ledger.
    l_ind = ExpenditureLedger(tmp_path / "l_ind.json", project_id="rmp-trial-2026")
    l_ind.register_run(
        run_id="ind01",
        plan_sha256="1" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=int(g3_env["derived_query_bytes_allowance"]),
    )
    l_ind.reserve(
        "r1",
        run_id="ind01",
        phase="p",
        principal="builder",
        job_kind="query",
        reserved_bytes=10_000_000,
        halt_on_breach=True,
    )
    with pytest.raises(BudgetExceededError, match="Individual run budget breached"):
        l_ind.settle_succeeded(
            "r1", actual_bytes_billed=200 * 1024**3, job_ids=["j1"], expected_job_ids=["j1"]
        )
    assert l_ind.snapshot()["ledger_halted"] is True

    # 2. Gate 3 cumulative breach across runs halts ledger when halt_on_breach=True.
    l_g3 = ExpenditureLedger(tmp_path / "l_g3.json", project_id="rmp-trial-2026")
    l_g3.register_run(
        run_id="g3a01",
        plan_sha256="2" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=int(g3_env["derived_query_bytes_allowance"]),
    )
    l_g3.reserve(
        "r1",
        run_id="g3a01",
        phase="p",
        principal="builder",
        job_kind="query",
        reserved_bytes=75 * 1024**3,
        halt_on_breach=True,
    )
    l_g3.settle_succeeded(
        "r1", actual_bytes_billed=75 * 1024**3, job_ids=["j1"], expected_job_ids=["j1"]
    )
    l_g3.register_run(
        run_id="g3b01",
        plan_sha256="3" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=int(g3_env["derived_query_bytes_allowance"]),
    )
    with pytest.raises(BudgetExceededError, match="Cumulative Gate 3 ceiling exceeded"):
        l_g3.reserve(
            "r2",
            run_id="g3b01",
            phase="p",
            principal="builder",
            job_kind="query",
            reserved_bytes=30 * 1024**3,
            halt_on_breach=True,
        )
    assert l_g3.snapshot()["ledger_halted"] is True

    # 3. Cumulative CA$15 campaign breach halts ledger when halt_on_breach=True.
    g4_env = derive_budget_envelope(MAX_EXPENDITURE_CAD, ("enterprise", "stress"))
    l_cum = ExpenditureLedger(tmp_path / "l_cum.json", project_id="rmp-trial-2026")
    l_cum.register_run(
        run_id="g3c01",
        plan_sha256="4" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=int(g3_env["derived_query_bytes_allowance"]),
    )
    l_cum.reserve(
        "r1",
        run_id="g3c01",
        phase="p",
        principal="builder",
        job_kind="query",
        reserved_bytes=80 * 1024**3,
        halt_on_breach=True,
    )
    l_cum.settle_succeeded(
        "r1", actual_bytes_billed=80 * 1024**3, job_ids=["j1"], expected_job_ids=["j1"]
    )
    l_cum.register_run(
        run_id="g4c01",
        plan_sha256="5" * 64,
        gate="gate_4_scale_campaign",
        approved_budget_cad=MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal(g4_env["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(g4_env["derived_query_bytes_allowance"]),
    )
    with pytest.raises(BudgetExceededError, match="Cumulative campaign ceiling exceeded"):
        l_cum.reserve(
            "r2",
            run_id="g4c01",
            phase="stress",
            principal="builder",
            job_kind="query",
            reserved_bytes=int(Decimal("1.45") * Decimal(1024**4)),
            halt_on_breach=True,
        )
    assert l_cum.snapshot()["ledger_halted"] is True


def test_plan_binds_all_execution_files_expiry_and_tamper_rejection():
    now = datetime(2026, 12, 25, 0, 0, tzinfo=timezone.utc)
    env = build_plan("rmp-trial-2026", "ab12cd", profiles=("fixture",), now=now)
    approved = env["plan_sha256"]
    verified = verify_plan_for_execution(env, approved, now=now + timedelta(hours=1))
    assert verified["gate"] == "gate_3_fixture_smoke"
    assert verified["limits"]["approved_budget_cad"] == "1.00"

    bound = set(verified["source_sha256"])
    for expected_file in (
        "bigquery_dbt/dbt_project.yml",
        "bigquery_dbt/profiles.yml",
        "bigquery_dbt/macros/bigquery_helpers.sql",
        "infra/bigquery-acceptance/main.tf",
        "infra/bigquery-acceptance/iam.tf",
        "infra/bigquery-acceptance/.terraform.lock.hcl",
        "infra/bigquery-acceptance/tests/acceptance.tftest.hcl",
        "scripts/teardown_bigquery.py",
        "scripts/check_bigquery_teardown.py",
        "scripts/check_bigquery_preservation.py",
        "src/revenue_platform/bigquery_guard.py",
        "src/revenue_platform/runtime.py",
        "src/revenue_platform/generator.py",
        "data/expected.json",
        "requirements-bigquery.lock",
    ):
        assert expected_file in bound, f"Missing plan binding: {expected_file}"

    with pytest.raises(ValueError, match="Approved plan digest"):
        verify_plan_for_execution(env, "0" * 64, now=now + timedelta(hours=1))

    with pytest.raises(ValueError, match="expired"):
        verify_plan_for_execution(env, approved, now=now + timedelta(hours=25))

    tampered = {"plan_sha256": approved, "plan": {**env["plan"], "profiles": ["stress"]}}
    with pytest.raises(ValueError, match="embedded plan_sha256"):
        verify_plan_for_execution(tampered, approved, now=now + timedelta(hours=1))


def test_p0_06_preflight_binding_verification():
    now = datetime(2026, 12, 25, 12, 0, tzinfo=timezone.utc)
    plan_env = build_plan("rmp-trial-2026", "ab12cd", profiles=("fixture",), now=now)

    clean_collisions = evaluate_collision_results(
        {k: "ABSENT" for k in ("raw", "build", "opt", "full", "publish", "consumer")},
        "ABSENT",
        {k: "ABSENT" for k in ("loader", "builder", "regional_reader", "exec_reader")},
        custom_role_state="ABSENT",
    )
    passing_gcp = {
        "executed": True,
        "project_state": "ACTIVE",
        "billing_enabled": True,
        "missing_required_apis": [],
        "collisions": clean_collisions,
        "owner_trial_credit_confirmed": True,
    }
    passing_gcp["readiness"] = evaluate_preflight_readiness(
        passing_gcp, plan_sha256=plan_env["plan_sha256"]
    )

    sealed = build_sealed_preflight_report(
        project_id="rmp-trial-2026",
        run_id="ab12cd",
        location="us-central1",
        plan_sha256=plan_env["plan_sha256"],
        gcp_readonly_override=passing_gcp,
        now=now,
    )
    assert (
        verify_preflight_binding(sealed, plan_env, now=now + timedelta(hours=1))["binding"][
            "run_id"
        ]
        == "ab12cd"
    )

    # Blocker 3 regression: preflight WITHOUT plan_sha256 MUST fail readiness AND fail verify_preflight_binding!
    unbound = build_sealed_preflight_report(
        project_id="rmp-trial-2026",
        run_id="ab12cd",
        location="us-central1",
        plan_sha256=None,
        gcp_readonly_override=passing_gcp,
        now=now,
    )
    assert unbound["gcp_readonly"]["readiness"]["preflight_passed"] is False
    assert (
        "missing_approved_plan_sha256_binding" in unbound["gcp_readonly"]["readiness"]["blockers"]
    )
    with pytest.raises(PermissionError, match="did not pass|plan_sha256"):
        verify_preflight_binding(unbound, plan_env, now=now)

    with pytest.raises(PermissionError, match="preflight_sha256"):
        verify_preflight_binding({**sealed, "preflight_sha256": "0" * 64}, plan_env, now=now)

    wrong_run = build_sealed_preflight_report(
        project_id="rmp-trial-2026",
        run_id="zz99zz",
        location="us-central1",
        plan_sha256=plan_env["plan_sha256"],
        gcp_readonly_override=passing_gcp,
        now=now,
    )
    with pytest.raises(PermissionError, match="run_id"):
        verify_preflight_binding(wrong_run, plan_env, now=now)

    wrong_proj = build_sealed_preflight_report(
        project_id="other-trial-2026",
        run_id="ab12cd",
        location="us-central1",
        plan_sha256=plan_env["plan_sha256"],
        gcp_readonly_override=passing_gcp,
        now=now,
    )
    with pytest.raises(PermissionError, match="project_hash"):
        verify_preflight_binding(wrong_proj, plan_env, now=now)

    wrong_loc = build_sealed_preflight_report(
        project_id="rmp-trial-2026",
        run_id="ab12cd",
        location="us-east1",
        plan_sha256=plan_env["plan_sha256"],
        gcp_readonly_override=passing_gcp,
        now=now,
    )
    with pytest.raises(PermissionError, match="location"):
        verify_preflight_binding(wrong_loc, plan_env, now=now)

    wrong_plan = build_sealed_preflight_report(
        project_id="rmp-trial-2026",
        run_id="ab12cd",
        location="us-central1",
        plan_sha256="f" * 64,
        gcp_readonly_override=passing_gcp,
        now=now,
    )
    with pytest.raises(PermissionError, match="plan_sha256"):
        verify_preflight_binding(wrong_plan, plan_env, now=now)

    with pytest.raises(PermissionError, match="expired"):
        verify_preflight_binding(sealed, plan_env, now=now + timedelta(hours=25))


def test_blocker3_teardown_authorization_verifies_plan_integrity_and_run_intent():
    """Blocker 3 regression: verify plan integrity and run-intent binding before any destructive teardown."""
    plan_env = build_plan("rmp-trial-2026", "ab12cd", profiles=("fixture",))
    proj_hash = hashlib.sha256(b"rmp-trial-2026").hexdigest()[:16]
    valid_intent = {
        "plan_sha256": plan_env["plan_sha256"],
        "project_hash": proj_hash,
        "run_id": "ab12cd",
        "status": "completed",
        "recorded_job_ids": ["j1"],
    }
    auth = verify_teardown_authorization(plan_env, plan_env["plan_sha256"], valid_intent)
    assert auth["run_id"] == "ab12cd" and len(auth["run_intent_sha256"]) == 64

    # Tampered plan payload rejected before teardown.
    tampered_plan = {
        "plan_sha256": plan_env["plan_sha256"],
        "plan": {**plan_env["plan"], "profiles": ["stress"]},
    }
    with pytest.raises(PermissionError, match="plan_sha256 integrity"):
        verify_teardown_authorization(tampered_plan, plan_env["plan_sha256"], valid_intent)

    # Wrong approved digest rejected.
    with pytest.raises(PermissionError, match="Approved plan digest"):
        verify_teardown_authorization(plan_env, "0" * 64, valid_intent)

    # Missing or mismatched run_intent rejected.
    with pytest.raises(PermissionError, match="valid run-intent.json"):
        verify_teardown_authorization(plan_env, plan_env["plan_sha256"], {})
    with pytest.raises(PermissionError, match="run-intent.json plan_sha256"):
        verify_teardown_authorization(
            plan_env, plan_env["plan_sha256"], {**valid_intent, "plan_sha256": "0" * 64}
        )
    with pytest.raises(PermissionError, match="run-intent.json run_id"):
        verify_teardown_authorization(
            plan_env, plan_env["plan_sha256"], {**valid_intent, "run_id": "zz99zz"}
        )
    with pytest.raises(PermissionError, match="run-intent.json project_hash"):
        verify_teardown_authorization(
            plan_env, plan_env["plan_sha256"], {**valid_intent, "project_hash": "0" * 16}
        )
    with pytest.raises(PermissionError, match="unrecognized status"):
        verify_teardown_authorization(
            plan_env, plan_env["plan_sha256"], {**valid_intent, "status": "forged"}
        )


def test_normalize_bigquery_value_preserves_decimal_temporal_and_rejects_float_metrics():
    assert (
        normalize_bigquery_value(Decimal("754391234.50000000"), column_name="value")
        == "754391234.50000000"
    )
    assert normalize_bigquery_value(date(2026, 3, 31), column_name="period_end") == "2026-03-31"
    assert (
        normalize_bigquery_value(datetime(2026, 12, 25, 18, 0, tzinfo=timezone.utc))
        == "2026-12-25T18:00:00+00:00"
    )
    assert normalize_bigquery_value(None, column_name="numerator") is None

    row = normalize_bigquery_row({"value": Decimal("0.33333333"), "period_end": date(2026, 3, 31)})
    assert row == {"value": "0.33333333", "period_end": "2026-03-31"}

    with pytest.raises(TypeError, match="lossy float"):
        normalize_bigquery_value(123.45, column_name="value")


def test_cost_summary_accounts_for_9d_bq_retention_and_0s_gcs_soft_delete():
    summary = estimate_cost_summary(
        330 * 1024**3,
        approved_budget_cad=MAX_EXPENDITURE_CAD,
        bq_peak_logical_gib=Decimal("20"),
        gcs_peak_gib=Decimal("1"),
    )
    assert summary["within_cad_ceiling"] is True
    assert summary["retention_accounting"]["bq_max_time_travel_hours"] == 48
    assert summary["retention_accounting"]["bq_failsafe_days"] == 7
    assert summary["retention_accounting"]["bq_total_retention_days"] == 9
    assert summary["retention_accounting"]["gcs_soft_delete_retention_seconds"] == 0
    assert Decimal(summary["conservative_total_cad_at_1_45"]) < Decimal("5.00")


def test_redaction_removes_project_and_principals_while_keeping_job_ids():
    raw = {
        "project": "my-secret-proj-123",
        "job_id": "d59a1ff0-0672-4543-88cc-806a61990676",
        "owner": "owner@example.com",
        "nested": ["gs://my-secret-proj-123-bucket/file.csv"],
    }
    redacted = redact_record(
        raw, project_id="my-secret-proj-123", redacted_emails=("owner@example.com",)
    )
    assert redacted["project"] == "<execution-project>"
    assert redacted["owner"] == "<redacted-principal>"
    assert redacted["job_id"] == "d59a1ff0-0672-4543-88cc-806a61990676"
    assert "my-secret-proj-123" not in str(redacted)


def test_preserved_repository_files_remain_byte_identical():
    res = verify_preserved_repository_files(allow_verify_in_progress=True)
    assert res["status"] == "passed"
    assert res["preserved_checks_passed"] >= 100


def test_audited_ledger_continuation_reconciles_prior_run_without_resetting_budget(tmp_path):
    """Verify audited halt clearance preserves prior committed spend and unchanged CA$1.00 Gate 3 cap."""
    from revenue_platform.bigquery_acceptance import (
        CAMPAIGN_PRINCIPAL_ROLES,
        evaluate_teardown_audit,
    )
    from revenue_platform.runtime import digest

    plan1 = build_plan("rmp-trial-2026", "g3fix01", profiles=("fixture",))
    proj_hash = hashlib.sha256(b"rmp-trial-2026").hexdigest()[:16]
    ledger_path = tmp_path / "campaign-ledger.json"
    ledger = ExpenditureLedger(ledger_path, project_id="rmp-trial-2026")
    lim1 = plan1["plan"]["limits"]
    ledger.register_run(
        run_id="g3fix01",
        plan_sha256=plan1["plan_sha256"],
        gate="gate_3_fixture_smoke",
        approved_budget_cad=Decimal(lim1["approved_budget_cad"]),
        non_query_reserve_cad=Decimal(lim1["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(lim1["derived_query_bytes_allowance"]),
    )
    ledger.reserve(
        "j1",
        run_id="g3fix01",
        phase="p1",
        principal="builder",
        job_kind="dbt_query",
        reserved_bytes=100_000_000,
    )
    ledger.settle_succeeded(
        "j1", actual_bytes_billed=775_946_240, job_ids=["job-a"], expected_job_ids=["job-a"]
    )
    ledger.halt("Incomplete JOBS_BY_USER telemetry")

    run_intent = {
        "plan_sha256": plan1["plan_sha256"],
        "project_hash": proj_hash,
        "run_id": "g3fix01",
        "status": "failed",
        "recorded_job_ids": ["job-a"],
    }
    td_summary = evaluate_teardown_audit(
        dataset_checks={k: True for k in ("raw", "build", "opt", "full", "publish", "consumer")},
        bucket_absent=True,
        service_account_checks={k: True for k in CAMPAIGN_PRINCIPAL_ROLES},
        custom_role_deleted=True,
        jobs_terminated_by_principal={k: 0 for k in CAMPAIGN_PRINCIPAL_ROLES},
        provider_observations={
            "dataset_http_status": {
                k: 404 for k in ("raw", "build", "opt", "full", "publish", "consumer")
            },
            "bucket_http_status": 404,
            "service_account_http_status": {k: 404 for k in CAMPAIGN_PRINCIPAL_ROLES},
            "custom_role_status": "deleted",
            "job_termination": {
                "probe_source": "provider_bigquery_api",
                "all_users_active_scan_completed": True,
                "active_campaign_jobs_observed": 0,
                "recorded_jobs_checked_count": 1,
                "recorded_jobs_terminal_count": 1,
                "non_terminal_recorded_jobs": [],
            },
        },
        expected_recorded_job_count=1,
    )
    td_body = {
        "plan_sha256": plan1["plan_sha256"],
        "run_id": "g3fix01",
        "project_hash": proj_hash,
        "run_intent_sha256": digest(run_intent),
        **td_summary,
    }
    td_valid = {"teardown_audit_sha256": digest(td_body), **td_body}

    # Tampered teardown digest or mismatched run_intent rejected.
    with pytest.raises(ValueError, match="teardown_audit_sha256"):
        ledger.clear_halt_after_reconciliation(
            reconciled_run_id="g3fix01",
            run_intent=run_intent,
            teardown_audit={**td_valid, "teardown_audit_sha256": "0" * 64},
            resolution_note="test",
        )
    with pytest.raises(ValueError, match="does not match reconciled run"):
        ledger.clear_halt_after_reconciliation(
            reconciled_run_id="g3fix01",
            run_intent={**run_intent, "run_id": "other01"},
            teardown_audit=td_valid,
            resolution_note="test",
        )

    # Valid reconciliation clears halt while preserving 100% of g3fix01 spend & CA$1.00 Gate 3 cap.
    res = ledger.clear_halt_after_reconciliation(
        reconciled_run_id="g3fix01",
        run_intent=run_intent,
        teardown_audit=td_valid,
        resolution_note="g3fix01 teardown verified 404; bounded telemetry polling added for g3fix02",
    )
    snap = ledger.snapshot()
    assert snap["ledger_halted"] is False
    assert snap["committed_query_bytes"] == 775_946_240
    assert Decimal(snap["gate3_total_exposed_cad"]) == Decimal("0.1064")
    assert Decimal(res["remaining_gate3_budget_cad"]) == Decimal("0.8936")
    assert len(snap["halt_resolutions"]) == 1

    # Register g3fix02 with remaining CA$0.89 budget; cumulative Gate 3 ceiling remains strictly CA$1.00.
    env2 = derive_budget_envelope(Decimal("0.89"), ("fixture",))
    ledger.register_run(
        run_id="g3fix02",
        plan_sha256="2" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=Decimal("0.89"),
        non_query_reserve_cad=Decimal(env2["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(env2["derived_query_bytes_allowance"]),
    )
    # 95.8 GiB fits inside g3fix02's own 0.89 envelope? ~CA$0.7897 + 0.10 + 0.1064 = 0.9961 <= 1.00;
    # 97 GiB (~CA$0.7996 + 0.2064 = 1.0060 > 1.00) MUST be refused by cumulative Gate 3 CA$1.00 ceiling!
    with pytest.raises(
        BudgetExceededError, match="Run budget exceeded|Cumulative Gate 3 ceiling exceeded"
    ):
        ledger.reserve(
            "over_g3",
            run_id="g3fix02",
            phase="p",
            principal="builder",
            job_kind="query",
            reserved_bytes=97 * 1024**3,
            halt_on_breach=True,
        )
    assert ledger.snapshot()["ledger_halted"] is True

    # Also prove unresolved ambiguous held bytes block halt clearance.
    l_ambig = ExpenditureLedger(tmp_path / "ambig-ledger.json", project_id="rmp-trial-2026")
    l_ambig.register_run(
        run_id="g3fix01",
        plan_sha256=plan1["plan_sha256"],
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=int(lim1["derived_query_bytes_allowance"]),
    )
    l_ambig.reserve(
        "r_amb",
        run_id="g3fix01",
        phase="p",
        principal="builder",
        job_kind="query",
        reserved_bytes=50_000_000,
    )
    l_ambig.settle_failed_or_ambiguous(
        "r_amb", actual_bytes_billed=None, reason="timeout", halt_on_ambiguous=True
    )
    with pytest.raises(ValueError, match="ambiguous/unbilled bytes remain held"):
        l_ambig.clear_halt_after_reconciliation(
            reconciled_run_id="g3fix01",
            run_intent=run_intent,
            teardown_audit=td_valid,
            resolution_note="should fail",
        )


def test_rls_redacted_settlement_retains_full_reservation_and_reconciles_verified_ddl(tmp_path):
    """Verify RLS billing redaction retains full reservation (never 0) and DDL halt reconciliation keeps prior spend."""
    from revenue_platform.bigquery_acceptance import (
        CAMPAIGN_PRINCIPAL_ROLES,
        evaluate_teardown_audit,
    )
    from revenue_platform.runtime import digest

    env = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))
    led = ExpenditureLedger(tmp_path / "rls-ledger.json", project_id="rmp-trial-2026")
    led.register_run(
        run_id="g3fix03",
        plan_sha256="a" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=int(env["derived_query_bytes_allowance"]),
    )

    # 1. RLS-redacted reader_query retains COMPLETE pre-authorized 100 MB reservation (explicitly distinguished from confirmed bytes).
    led.reserve(
        "read_north",
        run_id="g3fix03",
        phase="fixture_rbac",
        principal="regional_reader",
        job_kind="reader_query",
        reserved_bytes=100_000_000,
        halt_on_breach=True,
    )
    rec = led.settle_rls_redacted(
        "read_north",
        job_id="job-rls-north",
        statement_type="SELECT",
        terminal_state="DONE",
        owner_audit_checked=True,
        owner_observed_bytes_billed=None,
    )
    assert rec["outcome"] == "succeeded_rls_billing_redacted_reservation_retained"
    assert rec["actual_bytes_billed"] is None and rec["charged_bytes"] == 100_000_000
    snap = led.snapshot()
    assert snap["ledger_halted"] is False
    assert snap["rls_redacted_reserved_bytes"] == 100_000_000
    assert snap["confirmed_billed_query_bytes"] == 0
    assert snap["committed_query_bytes"] == 100_000_000

    # 2. When owner-visible audit DOES observe exact bytes billed, settle as confirmed bytes (not redacted).
    led.reserve(
        "read_exec",
        run_id="g3fix03",
        phase="fixture_rbac",
        principal="exec_reader",
        job_kind="reader_query",
        reserved_bytes=100_000_000,
        halt_on_breach=True,
    )
    rec2 = led.settle_rls_redacted(
        "read_exec",
        job_id="job-rls-exec",
        statement_type="SELECT",
        terminal_state="DONE",
        owner_audit_checked=True,
        owner_observed_bytes_billed=10_485_760,
    )
    assert rec2["outcome"] == "succeeded" and rec2["charged_bytes"] == 10_485_760
    snap2 = led.snapshot()
    assert snap2["confirmed_billed_query_bytes"] == 10_485_760
    assert snap2["rls_redacted_reserved_bytes"] == 100_000_000

    # 3. Refuse RLS-redacted settlement for non-reader builder queries or without owner audit check.
    led.reserve(
        "builder_q",
        run_id="g3fix03",
        phase="fixture_checks",
        principal="builder",
        job_kind="query",
        reserved_bytes=50_000_000,
    )
    with pytest.raises(ValueError, match="only permitted for authorized reader_query"):
        led.settle_rls_redacted(
            "builder_q",
            job_id="job-builder",
            statement_type="SELECT",
            terminal_state="DONE",
            owner_audit_checked=True,
            owner_observed_bytes_billed=None,
        )
    with pytest.raises(ValueError, match="owner-visible job audit"):
        led.settle_rls_redacted(
            "builder_q",
            job_id="job-builder",
            statement_type="SELECT",
            terminal_state="DONE",
            owner_audit_checked=False,
            owner_observed_bytes_billed=None,
        )
    led.settle_succeeded(
        "builder_q",
        actual_bytes_billed=10_485_760,
        job_ids=["job-builder"],
        expected_job_ids=["job-builder"],
    )

    # 4. Reconciling a held CREATE_ROW_ACCESS_POLICY DDL reservation preserves 100% of retained spend and rejects non-DDL.
    plan2 = build_plan("rmp-trial-2026", "g3fix02", profiles=("fixture",))
    proj_hash = hashlib.sha256(b"rmp-trial-2026").hexdigest()[:16]
    l_ddl = ExpenditureLedger(tmp_path / "ddl-reconcile.json", project_id="rmp-trial-2026")
    l_ddl.register_run(
        run_id="g3fix02",
        plan_sha256=plan2["plan_sha256"],
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=int(plan2["plan"]["limits"]["derived_query_bytes_allowance"]),
    )
    l_ddl.reserve(
        "r_ddl",
        run_id="g3fix02",
        phase="fixture_checks",
        principal="builder",
        job_kind="query",
        reserved_bytes=100_000_000,
    )
    l_ddl.settle_succeeded(
        "r_ddl", actual_bytes_billed=None, job_ids=["job-rls-ddl"], expected_job_ids=["job-rls-ddl"]
    )
    assert l_ddl.snapshot()["ledger_halted"] is True

    intent2 = {
        "plan_sha256": plan2["plan_sha256"],
        "project_hash": proj_hash,
        "run_id": "g3fix02",
        "status": "halted_budget_breach",
        "recorded_job_ids": ["job-rls-ddl"],
    }
    td_sum = evaluate_teardown_audit(
        dataset_checks={k: True for k in ("raw", "build", "opt", "full", "publish", "consumer")},
        bucket_absent=True,
        service_account_checks={k: True for k in CAMPAIGN_PRINCIPAL_ROLES},
        custom_role_deleted=True,
        jobs_terminated_by_principal={k: 0 for k in CAMPAIGN_PRINCIPAL_ROLES},
        provider_observations={
            "dataset_http_status": {
                k: 404 for k in ("raw", "build", "opt", "full", "publish", "consumer")
            },
            "bucket_http_status": 404,
            "service_account_http_status": {k: 404 for k in CAMPAIGN_PRINCIPAL_ROLES},
            "custom_role_status": "deleted",
            "job_termination": {
                "probe_source": "provider_bigquery_api",
                "all_users_active_scan_completed": True,
                "active_campaign_jobs_observed": 0,
                "recorded_jobs_checked_count": 1,
                "recorded_jobs_terminal_count": 1,
                "non_terminal_recorded_jobs": [],
            },
        },
        expected_recorded_job_count=1,
    )
    td_body = {
        "plan_sha256": plan2["plan_sha256"],
        "run_id": "g3fix02",
        "project_hash": proj_hash,
        "run_intent_sha256": digest(intent2),
        **td_sum,
    }
    td2 = {"teardown_audit_sha256": digest(td_body), **td_body}

    # Fake SELECT proof with billing_tier=0 MUST be rejected!
    with pytest.raises(ValueError, match="ambiguous/unbilled bytes remain held"):
        l_ddl.clear_halt_after_reconciliation(
            reconciled_run_id="g3fix02",
            run_intent=intent2,
            teardown_audit=td2,
            resolution_note="bad select",
            verified_held_ddl_jobs=[
                {
                    "reservation_id": "r_ddl",
                    "job_id": "job-rls-ddl",
                    "state": "DONE",
                    "error_result": None,
                    "statement_type": "SELECT",
                    "ddl_operation_performed": "CREATE",
                    "ddl_target_table_id": "published_metric_values",
                    "total_bytes_processed": None,
                    "total_slot_ms": 0,
                    "billing_tier": 0,
                    "total_bytes_billed": None,
                }
            ],
        )

    # Genuine CREATE_ROW_ACCESS_POLICY proof clears halt WITHOUT reducing committed_query_bytes or held bytes!
    res = l_ddl.clear_halt_after_reconciliation(
        reconciled_run_id="g3fix02",
        run_intent=intent2,
        teardown_audit=td2,
        resolution_note="verified metadata-only CREATE_ROW_ACCESS_POLICY DDL; exposure preserved",
        verified_held_ddl_jobs=[
            {
                "reservation_id": "r_ddl",
                "job_id": "job-rls-ddl",
                "state": "DONE",
                "error_result": None,
                "statement_type": "CREATE_ROW_ACCESS_POLICY",
                "ddl_operation_performed": "CREATE",
                "ddl_target_table_id": "published_metric_values",
                "total_bytes_processed": None,
                "total_slot_ms": 0,
                "billing_tier": 0,
                "total_bytes_billed": None,
            }
        ],
    )
    snap_after = l_ddl.snapshot()
    assert snap_after["ledger_halted"] is False
    assert snap_after["committed_query_bytes"] == 100_000_000
    assert snap_after["ambiguous_or_failed_held_bytes"] == 100_000_000
    assert res["reconciled_held_ddl_reservations"] == ["r_ddl"]
