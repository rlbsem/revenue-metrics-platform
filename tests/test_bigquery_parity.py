"""Cross-engine parity, P0-02 BIGNUMERIC single-rounding precision, and P0-03 Arm A + Arm B incremental correctness tests (zero cloud calls).

Covers:
- Exact 15-model parity across untouched dbt/, bigquery_dbt/ Arm A, and bigquery_dbt/ Arm B.
- P0-02: Zero incompatible BigQuery parameterized decimal casts, elimination of NUMERIC 9-scale
  double rounding (including the independently reproduced 1/31 regression: 0.03225806 vs 0.03225807),
  precision boundary cases, and zero-denominator NULL semantics.
- P0-03: Consistent deletion-aware change detection across BOTH Arm A and Arm B, reproducing the
  E11/O6 partial-deletion failure, forward-date moves beyond period_end, deletion-only corrections,
  repeated idempotent replay, and independent full-refresh parity across all 15 models.
"""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP, localcontext
import json
import os
from pathlib import Path
import subprocess
import sys

import duckdb
import pytest

from revenue_platform.bigquery_controls import verify_preserved_repository_files
from revenue_platform.runtime import MODELS, ROOT, add_correction, load_local, run_dbt

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from check_bigquery_preservation import (  # noqa: E402
    PARAMETERIZED_DECIMAL_CAST_RE,
    check_query_comment_job_labeling,
    compile_bigquery_arms,
    render_bigquery_sql_offline,
)
from verify_bigquery import main as verify_bigquery_cli  # noqa: E402


def _run_bigquery_dbt_local(
    database: Path,
    workspace: Path,
    *,
    full_refresh: bool = False,
    extra_vars: dict | None = None,
) -> Path:
    workspace.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env.update(
        REVENUE_DB=str(database.resolve()),
        REVENUE_RAW_SCHEMA="raw",
        RMP_BQ_RUN_ID="local01",
        RMP_BQ_PHASE="local_check",
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
        PYTHONIOENCODING="utf-8",
    )
    executable = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    cmd = [
        str(executable),
        "--no-use-colors",
        "build",
        "--project-dir",
        str(ROOT / "bigquery_dbt"),
        "--profiles-dir",
        str(ROOT / "bigquery_dbt"),
        "--target",
        "local_check",
        "--target-path",
        str((workspace / "dbt-target").resolve()),
        "--log-path",
        str((workspace / "dbt-logs").resolve()),
        "--vars",
        json.dumps({"arr_policy": "1.0", **(extra_vars or {})}),
    ]
    if full_refresh:
        cmd.append("--full-refresh")
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True, encoding="utf-8")
    (workspace / "dbt-build.log").write_text(proc.stdout + proc.stderr, encoding="utf-8")
    assert proc.returncode == 0, f"bigquery_dbt local_check failed:\n{proc.stdout}\n{proc.stderr}"
    return workspace / "dbt-target"


def _snapshot_local_opportunity_keys(
    database: Path, table_name: str = "analytics._rmp_opportunity_keys"
) -> str:
    """Exact 9-column stg_opportunities snapshot matching build_opportunity_keys_checkpoint_sql (P0-03)."""
    with duckdb.connect(str(database)) as conn:
        conn.execute(
            f"CREATE OR REPLACE TABLE {table_name} AS "
            "SELECT event_id, opportunity_id, account_id, created_date, effective_date, "
            "stage, amount_cents, origin, ingest_seq FROM analytics.stg_opportunities"
        )
    return table_name


def _assert_all_15_models_equal(left_db: Path, right_db: Path):
    with (
        duckdb.connect(str(left_db), read_only=True) as lconn,
        duckdb.connect(str(right_db), read_only=True) as rconn,
    ):
        for model in MODELS:
            lcur = lconn.execute(f"SELECT * FROM analytics.{model}")
            rcur = rconn.execute(f"SELECT * FROM analytics.{model}")
            lcols = [c[0].lower() for c in lcur.description]
            rcols = [c[0].lower() for c in rcur.description]
            assert lcols == rcols, f"Column contract mismatch on {model}: {lcols} vs {rcols}"
            lrows = sorted(lcur.fetchall(), key=lambda r: [str(v) for v in r])
            rrows = sorted(rcur.fetchall(), key=lambda r: [str(v) for v in r])
            assert lrows == rrows, f"Row multiset mismatch on {model}"


def test_bigquery_dbt_exact_15_model_parity_against_untouched_dbt(tmp_path):
    orig_db = tmp_path / "orig.duckdb"
    bq_arm_a_db = tmp_path / "bq_arm_a.duckdb"
    bq_arm_b_db = tmp_path / "bq_arm_b.duckdb"

    for db in (orig_db, bq_arm_a_db, bq_arm_b_db):
        load_local(db, late=False)

    run_dbt(orig_db, tmp_path / "orig_init", full_refresh=True)
    _run_bigquery_dbt_local(bq_arm_a_db, tmp_path / "a_init", full_refresh=True)
    _run_bigquery_dbt_local(
        bq_arm_b_db,
        tmp_path / "b_init",
        full_refresh=True,
        extra_vars={"bq_selective_pipeline": True, "bq_prior_ingest_seq": 0},
    )
    keys_a = _snapshot_local_opportunity_keys(bq_arm_a_db)
    keys_b = _snapshot_local_opportunity_keys(bq_arm_b_db)

    for db in (orig_db, bq_arm_a_db, bq_arm_b_db):
        add_correction(db)

    run_dbt(orig_db, tmp_path / "orig_incr")
    _run_bigquery_dbt_local(bq_arm_a_db, tmp_path / "a_incr", extra_vars={"bq_keys_table": keys_a})
    _run_bigquery_dbt_local(
        bq_arm_b_db,
        tmp_path / "b_incr",
        extra_vars={
            "bq_selective_pipeline": True,
            "bq_prior_ingest_seq": 1,
            "bq_keys_table": keys_b,
        },
    )
    _snapshot_local_opportunity_keys(bq_arm_b_db)
    # Repeated replay after advancing checkpoint must remain idempotent.
    _run_bigquery_dbt_local(
        bq_arm_b_db,
        tmp_path / "b_replay",
        extra_vars={
            "bq_selective_pipeline": True,
            "bq_prior_ingest_seq": 2,
            "bq_keys_table": keys_b,
        },
    )

    _assert_all_15_models_equal(orig_db, bq_arm_a_db)
    _assert_all_15_models_equal(orig_db, bq_arm_b_db)


def test_p0_03_e11_o6_partial_deletion_both_arms_full_15_model_parity(tmp_path):
    """P0-03 regression: reproduce the E11/O6 partial-deletion failure on BOTH Arm A and Arm B.

    O6 (account A2) has two events in the fixture: E10 (open, 2026-02-01, 450000) and E11 (lost, 2026-02-15, 450000).
    Deleting ONLY E11 (with zero new ingest_seq=2 rows) leaves O6 open through 2026-03-31.
    Both Arm A (non-selective) and Arm B (selective) must detect the exact event deletion via
    symmetric EXCEPT against _rmp_opportunity_keys and match independent full refresh across all 15 models.
    """
    arm_a_db = tmp_path / "arm_a_e11.duckdb"
    arm_b_db = tmp_path / "arm_b_e11.duckdb"
    full_db = tmp_path / "full_e11.duckdb"
    for db in (arm_a_db, arm_b_db, full_db):
        load_local(db, late=False)

    _run_bigquery_dbt_local(arm_a_db, tmp_path / "a_init", full_refresh=True)
    _run_bigquery_dbt_local(
        arm_b_db,
        tmp_path / "b_init",
        full_refresh=True,
        extra_vars={"bq_selective_pipeline": True, "bq_prior_ingest_seq": 0},
    )
    keys_a = _snapshot_local_opportunity_keys(arm_a_db)
    keys_b = _snapshot_local_opportunity_keys(arm_b_db)

    # Confirm O6 is initially closed ('lost') on 2026-03-31 before deleting E11.
    for db in (arm_a_db, arm_b_db):
        with duckdb.connect(str(db), read_only=True) as conn:
            stage_before = conn.execute(
                "SELECT stage FROM analytics.fct_opportunity_daily "
                "WHERE opportunity_id = 'O6' AND date_day = DATE '2026-03-31'"
            ).fetchone()[0]
            assert stage_before == "lost"

    # Partial deletion: delete ONLY E11 from O6, with zero ingest_seq=2 rows appended.
    for db in (arm_a_db, arm_b_db, full_db):
        with duckdb.connect(str(db)) as conn:
            conn.execute("DELETE FROM raw.opportunity_events WHERE event_id = 'E11'")

    _run_bigquery_dbt_local(arm_a_db, tmp_path / "a_e11_incr", extra_vars={"bq_keys_table": keys_a})
    _run_bigquery_dbt_local(
        arm_b_db,
        tmp_path / "b_e11_incr",
        extra_vars={
            "bq_selective_pipeline": True,
            "bq_prior_ingest_seq": 1,
            "bq_keys_table": keys_b,
        },
    )
    _run_bigquery_dbt_local(full_db, tmp_path / "full_e11_build", full_refresh=True)

    # Verify O6 is now 'open' on 2026-03-31 in BOTH Arm A and Arm B, and all 15 models match full refresh.
    for db in (arm_a_db, arm_b_db):
        with duckdb.connect(str(db), read_only=True) as conn:
            stage_after = conn.execute(
                "SELECT stage FROM analytics.fct_opportunity_daily "
                "WHERE opportunity_id = 'O6' AND date_day = DATE '2026-03-31'"
            ).fetchone()[0]
            assert stage_after == "open"

    _assert_all_15_models_equal(arm_a_db, full_db)
    _assert_all_15_models_equal(arm_b_db, full_db)


def test_p0_03_forward_date_beyond_period_end_and_disappearing_opportunity_both_arms(tmp_path):
    """P0-03 regression: opportunity moved past period_end vanishes from fct_opportunity_daily on BOTH arms."""
    arm_a_db = tmp_path / "arm_a_forward.duckdb"
    arm_b_db = tmp_path / "arm_b_forward.duckdb"
    full_db = tmp_path / "full_forward.duckdb"
    for db in (arm_a_db, arm_b_db, full_db):
        load_local(db, late=False)

    _run_bigquery_dbt_local(arm_a_db, tmp_path / "a_init", full_refresh=True)
    _run_bigquery_dbt_local(
        arm_b_db,
        tmp_path / "b_init",
        full_refresh=True,
        extra_vars={"bq_selective_pipeline": True, "bq_prior_ingest_seq": 0},
    )
    keys_a = _snapshot_local_opportunity_keys(arm_a_db)
    keys_b = _snapshot_local_opportunity_keys(arm_b_db)

    # Move open opportunity O3 (event E5, account A1, originally 2026-03-15) forward past period_end 2026-03-31!
    for db in (arm_a_db, arm_b_db, full_db):
        with duckdb.connect(str(db)) as conn:
            conn.execute(
                "INSERT INTO raw.opportunity_events VALUES "
                "('E5', 'O3', 'A1', DATE '2026-04-05', DATE '2026-04-05', 'open', 400000, 'Marketing', 2)"
            )

    _run_bigquery_dbt_local(
        arm_a_db, tmp_path / "a_forward_incr", extra_vars={"bq_keys_table": keys_a}
    )
    _run_bigquery_dbt_local(
        arm_b_db,
        tmp_path / "b_forward_incr",
        extra_vars={
            "bq_selective_pipeline": True,
            "bq_prior_ingest_seq": 1,
            "bq_keys_table": keys_b,
        },
    )
    _run_bigquery_dbt_local(full_db, tmp_path / "full_forward_build", full_refresh=True)

    for db in (arm_a_db, arm_b_db):
        with duckdb.connect(str(db), read_only=True) as conn:
            assert (
                conn.execute(
                    "SELECT COUNT(*) FROM analytics.fct_opportunity_daily WHERE opportunity_id = 'O3'"
                ).fetchone()[0]
                == 0
            )
            assert (
                conn.execute(
                    "SELECT COALESCE(SUM(pipeline_cents), 0) FROM analytics.mart_pipeline "
                    "WHERE account_id = 'A1' AND date_day = DATE '2026-03-31'"
                ).fetchone()[0]
                == 0
            )

    _assert_all_15_models_equal(arm_a_db, full_db)
    _assert_all_15_models_equal(arm_b_db, full_db)


def test_p0_03_deletion_only_correction_and_repeated_replay_both_arms(tmp_path):
    """P0-03 regression: pure deletion-only corrections (zero new ingest_seq rows) reconcile identically on BOTH arms."""
    arm_a_db = tmp_path / "arm_a_del.duckdb"
    arm_b_db = tmp_path / "arm_b_del.duckdb"
    full_db = tmp_path / "full_del.duckdb"
    for db in (arm_a_db, arm_b_db, full_db):
        load_local(db, late=False)

    _run_bigquery_dbt_local(arm_a_db, tmp_path / "a_init", full_refresh=True)
    _run_bigquery_dbt_local(
        arm_b_db,
        tmp_path / "b_init",
        full_refresh=True,
        extra_vars={"bq_selective_pipeline": True, "bq_prior_ingest_seq": 0},
    )
    keys_a = _snapshot_local_opportunity_keys(arm_a_db)
    keys_b = _snapshot_local_opportunity_keys(arm_b_db)

    # Pure deletion-only correction: delete O4 completely AND delete O6's lost event E11 with ZERO ingest_seq=2 rows.
    for db in (arm_a_db, arm_b_db, full_db):
        with duckdb.connect(str(db)) as conn:
            conn.execute("DELETE FROM raw.opportunity_events WHERE opportunity_id = 'O4'")
            conn.execute("DELETE FROM raw.opportunity_events WHERE event_id = 'E11'")

    _run_bigquery_dbt_local(arm_a_db, tmp_path / "a_del_incr", extra_vars={"bq_keys_table": keys_a})
    _run_bigquery_dbt_local(
        arm_b_db,
        tmp_path / "b_del_incr",
        extra_vars={
            "bq_selective_pipeline": True,
            "bq_prior_ingest_seq": 1,
            "bq_keys_table": keys_b,
        },
    )
    _snapshot_local_opportunity_keys(arm_a_db)
    _snapshot_local_opportunity_keys(arm_b_db)
    # Repeated replay after checkpoint update must remain identical to independent full refresh.
    _run_bigquery_dbt_local(
        arm_a_db, tmp_path / "a_del_replay", extra_vars={"bq_keys_table": keys_a}
    )
    _run_bigquery_dbt_local(
        arm_b_db,
        tmp_path / "b_del_replay",
        extra_vars={
            "bq_selective_pipeline": True,
            "bq_prior_ingest_seq": 1,
            "bq_keys_table": keys_b,
        },
    )
    _run_bigquery_dbt_local(full_db, tmp_path / "full_del_build", full_refresh=True)

    _assert_all_15_models_equal(arm_a_db, full_db)
    _assert_all_15_models_equal(arm_b_db, full_db)


def test_p0_02_eliminates_double_rounding_1_over_31_and_precision_boundaries():
    """P0-02 regression: BIGNUMERIC intermediate division + single ROUND eliminates NUMERIC scale-9 double rounding."""
    rendered = render_bigquery_sql_offline(
        {
            "bq_optimize_layout": True,
            "bq_selective_pipeline": True,
            "bq_prior_ingest_seq": 1,
            "bq_keys_table": "`offline.rmp_bq_offline_opt._rmp_opportunity_keys`",
        },
        incremental=True,
    )
    for name, sql in rendered.items():
        assert not PARAMETERIZED_DECIMAL_CAST_RE.search(sql), (
            f"BigQuery-incompatible parameterized decimal CAST in {name}: {sql}"
        )

    # Confirm rendered BigQuery SQL uses BIGNUMERIC intermediate arithmetic + single contractual ROUND.
    assert "as bignumeric) / nullif(cast(" in rendered["mart_cohorts"].lower()
    assert "as bignumeric) * 12 / nullif(cast(" in rendered["stg_subscriptions"].lower()
    assert "as bignumeric) / 100 as numeric)" in rendered["mart_discrepancy_bridge"].lower()
    assert "round(cast(value" not in rendered["mart_metric_values"].lower()

    def bq_numeric_scale9_double_round(num: int, den: int, scale: int) -> Decimal:
        # Models the OLD buggy BigQuery NUMERIC division (scale-9 intermediate round, then scale-8 ROUND).
        inter = (Decimal(num) / Decimal(den)).quantize(
            Decimal("0.000000001"), rounding=ROUND_HALF_UP
        )
        return inter.quantize(Decimal(10) ** -scale, rounding=ROUND_HALF_UP)

    def bq_bignumeric_single_round(num: int, den: int, scale: int) -> Decimal:
        # Models our FIXED BigQuery BIGNUMERIC division (76-digit precision, 38-scale intermediate, single contractual ROUND).
        with localcontext() as ctx:
            ctx.prec = 76
            inter = (Decimal(num) / Decimal(den)).quantize(
                Decimal(10) ** -38, rounding=ROUND_HALF_UP
            )
        return inter.quantize(Decimal(10) ** -scale, rounding=ROUND_HALF_UP)

    # Independently reproduced 1/31 double-rounding defect:
    # 1/31 = 0.032258064516... -> scale-9 NUMERIC wrongly rounds to 0.032258065 -> then 0.03225807!
    # BIGNUMERIC single-rounding produces exact contractual 0.03225806 (matching DuckDB).
    assert bq_numeric_scale9_double_round(1, 31, 8) == Decimal("0.03225807")
    assert bq_bignumeric_single_round(1, 31, 8) == Decimal("0.03225806")

    # Additional boundary cases verified against DuckDB contractual DECIMAL(18,8) / DECIMAL(18,2).
    boundary_ratios = (
        (1, 31, Decimal("0.03225806")),
        (1, 62, Decimal("0.01612903")),
        (2, 31, Decimal("0.06451613")),
        (1, 3, Decimal("0.33333333")),
        (2, 3, Decimal("0.66666667")),
        (1, 200_000_000, Decimal("0.00000001")),
    )
    with duckdb.connect(":memory:") as conn:
        for num, den, expected in boundary_ratios:
            assert bq_bignumeric_single_round(num, den, 8) == expected
            duck_val = conn.execute(
                f"SELECT CAST(ROUND({num} * 1.0 / NULLIF({den}, 0), 8) AS DECIMAL(18,8))"
            ).fetchone()[0]
            assert duck_val == expected, (
                f"Boundary ratio {num}/{den} drifted: {duck_val} != {expected}"
            )

        assert (
            conn.execute(
                "SELECT CAST(ROUND(0 * 1.0 / NULLIF(0, 0), 8) AS DECIMAL(18,8))"
            ).fetchone()[0]
            is None
        )
        assert conn.execute(
            "SELECT CAST(ROUND(-123456789 / 100.0, 2) AS DECIMAL(18,2))"
        ).fetchone()[0] == Decimal("-1234567.89")
        assert conn.execute(
            "SELECT CAST(ROUND(10000 * 12.0 / NULLIF(7, 0), 2) AS DECIMAL(18,2))"
        ).fetchone()[0] == Decimal("17142.86")
        assert bq_bignumeric_single_round(10000 * 12, 7, 2) == Decimal("17142.86")
        assert bq_bignumeric_single_round(-123456789, 100, 2) == Decimal("-1234567.89")


def test_bigquery_target_compiles_both_arms_with_valid_dialect():
    """Compile bigquery_dbt via dbt-bigquery when installed; otherwise verify offline BigQuery rendering without skipping.

    Preserved scripts/verify_fixture.py enforces zero skipped tests in the base requirements.lock
    environment (where dbt-bigquery is intentionally excluded). Setting RMP_REQUIRE_DBT_BIGQUERY=1
    (enforced in bigquery-readiness.yml) forbids fallback and requires full dbt-bigquery parse.
    """
    require_adapter = os.environ.get("RMP_REQUIRE_DBT_BIGQUERY", "").strip() == "1"
    try:
        import dbt.adapters.bigquery  # noqa: F401
    except ImportError:
        if require_adapter:
            raise
        arm_a = render_bigquery_sql_offline(incremental=False)
        arm_b = render_bigquery_sql_offline(
            {
                "bq_optimize_layout": True,
                "bq_selective_pipeline": True,
                "bq_prior_ingest_seq": 1,
                "bq_keys_table": "`offline.rmp_bq_offline_opt._rmp_opportunity_keys`",
            },
            incremental=True,
        )
        assert set(arm_a) == set(MODELS)
        assert set(arm_b) == set(MODELS)
        for name, sql in (*arm_a.items(), *arm_b.items()):
            assert not PARAMETERIZED_DECIMAL_CAST_RE.search(sql), (
                f"BigQuery-incompatible parameterized decimal CAST in {name}: {sql}"
            )
        check_query_comment_job_labeling()
        return

    compiled = compile_bigquery_arms()
    assert compiled["arm_a_unoptimized"] == {"models": 15, "tests": 30}
    assert compiled["arm_b_optimized_selective"] == {"models": 15, "tests": 30}


def test_verify_bigquery_cli_offline_plan_and_approval_gates(tmp_path):
    plan_file = tmp_path / "plan.json"
    # Duplicate profile selection rejected at CLI plan time.
    with pytest.raises(ValueError, match="Duplicate profile selection"):
        verify_bigquery_cli(
            [
                "plan",
                "--project",
                "rmp-offline-proj",
                "--run-id",
                "ab12cd",
                "--profiles",
                "fixture,fixture",
                "--output",
                str(plan_file),
            ]
        )

    rc = verify_bigquery_cli(
        [
            "plan",
            "--project",
            "rmp-offline-proj",
            "--run-id",
            "ab12cd",
            "--profiles",
            "fixture,enterprise",
            "--output",
            str(plan_file),
        ]
    )
    assert rc == 0
    env = json.loads(plan_file.read_text(encoding="utf-8"))
    assert len(env["plan_sha256"]) == 64

    preflight_file = tmp_path / "preflight.json"
    preflight_file.write_text(
        json.dumps(
            {"gcp_readonly": {"readiness": {"preflight_passed": False, "blockers": ["pending"]}}}
        ),
        encoding="utf-8",
    )

    with pytest.raises(PermissionError, match="approve-enterprise"):
        verify_bigquery_cli(
            [
                "execute",
                "--plan",
                str(plan_file),
                "--approved-sha256",
                env["plan_sha256"],
                "--preflight-report",
                str(preflight_file),
                "--output",
                str(tmp_path / "out"),
            ]
        )

    # Even with --approve-enterprise, unbound/unsealed preflight report fails closed.
    with pytest.raises(PermissionError, match="preflight_sha256"):
        verify_bigquery_cli(
            [
                "execute",
                "--plan",
                str(plan_file),
                "--approved-sha256",
                env["plan_sha256"],
                "--preflight-report",
                str(preflight_file),
                "--approve-enterprise",
                "--output",
                str(tmp_path / "out"),
            ]
        )

    assert verify_preserved_repository_files(allow_verify_in_progress=True)["status"] == "passed"
