"""Offline preservation, dialect, query-comment labeling, and parse integrity verification.

Executes zero cloud API calls and requires zero GCP credentials. Confirms:
1. All archived DuckDB, Snowflake, and performance baseline files remain byte-for-byte unchanged.
2. `dbt parse --target bigquery` succeeds cleanly for both Arm A (unoptimized) and Arm B
   (partitioned/clustered/selective), with exact 15 models, 30 dbt tests, and dbt-bigquery's
   actual `query-comment` `job-label: true` JSON labeling mechanism.
3. Rendered BigQuery GoogleSQL contains ZERO incompatible parameterized decimal casts,
   uses BIGNUMERIC intermediate division + single contractual ROUND (no double rounding),
   and applies symmetric EXCEPT DISTINCT deletion-aware discovery on BOTH Arm A and Arm B.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from jinja2 import Environment
import yaml

from revenue_platform.bigquery_controls import verify_preserved_repository_files
from revenue_platform.runtime import MODELS, ROOT, canonical

PARAMETERIZED_DECIMAL_CAST_RE = re.compile(
    r"\bcast\s*\([^)]*?\bas\s+(?:decimal|numeric|bignumeric)\s*\(\s*\d+",
    re.IGNORECASE | re.DOTALL,
)


class _TargetProxy:
    type = "bigquery"
    schema = "rmp_bq_offline_build"


class _DbtProxy:
    @staticmethod
    def type_string() -> str:
        return "string"


def render_bigquery_sql_offline(
    extra_vars: dict | None = None, *, incremental: bool = False
) -> dict[str, str]:
    """Render bigquery_dbt/ models with BigQuery Jinja context offline (zero credentials)."""
    vars_map = {
        "period_start": "2026-01-01",
        "period_end": "2026-03-31",
        "arr_policy": "1.0",
        "bq_optimize_layout": False,
        "bq_selective_pipeline": False,
        "bq_prior_ingest_seq": 0,
        "bq_keys_table": "",
        **(extra_vars or {}),
    }
    macros_src = (ROOT / "bigquery_dbt/macros/bigquery_helpers.sql").read_text(encoding="utf-8")
    env = Environment()
    env.globals.update(
        target=_TargetProxy(),
        dbt=_DbtProxy(),
        this="`offline.rmp_bq_offline_build.this_model`",
        is_incremental=lambda: incremental,
        var=lambda k, default=None: vars_map.get(k, default),
        ref=lambda name: f"`offline.rmp_bq_offline_build.{name}`",
        source=lambda src, tbl: f"`offline.rmp_bq_offline_raw.{tbl}`",
        config=lambda **kwargs: "",
    )
    rendered = {}
    for sql_file in sorted((ROOT / "bigquery_dbt/models").rglob("*.sql")):
        template = env.from_string(macros_src + "\n" + sql_file.read_text(encoding="utf-8"))
        rendered[sql_file.stem] = template.render().strip()
    return rendered


def check_query_comment_job_labeling() -> dict[str, str]:
    """Verify dbt_project.yml uses dbt-bigquery's actual query-comment job-label: true mechanism."""
    proj = yaml.safe_load((ROOT / "bigquery_dbt/dbt_project.yml").read_text(encoding="utf-8"))
    qc = proj.get("query-comment") or {}
    assert qc.get("job-label") is True, "dbt_project.yml must enable query-comment.job-label: true"
    raw_comment = str(qc.get("comment", ""))
    env = Environment()
    env.globals["env_var"] = lambda k, d="": {
        "RMP_BQ_RUN_ID": "ab12cd",
        "RMP_BQ_PHASE": "arm_a",
    }.get(k, d)
    rendered_comment = env.from_string(raw_comment).render()
    parsed = json.loads(rendered_comment)
    assert parsed == {
        "project": "revenue-metrics-platform",
        "run_id": "ab12cd",
        "phase": "arm_a",
        "managed_by": "dbt",
    }, f"Unexpected query-comment labels: {parsed}"
    return parsed


def check_dbt_manifest(target_dir: Path, *, expect_optimized: bool) -> dict[str, int]:
    manifest = json.loads((target_dir / "manifest.json").read_text(encoding="utf-8"))
    nodes = manifest["nodes"]
    models = {
        n["name"]: n
        for n in nodes.values()
        if n["resource_type"] == "model" and n["package_name"] == "revenue_metrics_bigquery"
    }
    tests = [
        n
        for n in nodes.values()
        if n["resource_type"] == "test" and n["package_name"] == "revenue_metrics_bigquery"
    ]
    assert set(models) == set(MODELS), f"Model inventory mismatch: {set(models) ^ set(MODELS)}"
    assert len(tests) == 30, f"Expected 30 dbt tests, found {len(tests)}"

    check_query_comment_job_labeling()

    fct_opp = models["fct_opportunity_daily"]
    assert fct_opp["config"]["materialized"] == "incremental"
    assert fct_opp["config"]["incremental_strategy"] == "merge"
    if expect_optimized:
        assert fct_opp["config"]["partition_by"]["field"] == "date_day"
        assert fct_opp["config"]["cluster_by"] == ["opportunity_id", "account_id"]
        assert models["mart_pipeline"]["config"]["partition_by"]["field"] == "date_day"
        assert models["mart_pipeline"]["config"]["cluster_by"] == ["account_id", "region"]
        assert models["mart_flows"]["config"]["partition_by"]["field"] == "event_date"
    else:
        assert fct_opp["config"].get("partition_by") is None

    rendered = render_bigquery_sql_offline(
        {
            "bq_optimize_layout": expect_optimized,
            "bq_selective_pipeline": expect_optimized,
            "bq_prior_ingest_seq": 1,
            "bq_keys_table": "`offline.rmp_bq_offline_build._rmp_opportunity_keys`",
        },
        incremental=True,
    )
    assert len(rendered) == 15
    for name, text in rendered.items():
        assert not re.search(r"\bvarchar\b", text, re.IGNORECASE), f"VARCHAR leaked into {name}"
        assert not re.search(r"\bdateadd\s*\(", text, re.IGNORECASE), (
            f"Snowflake dateadd leaked into {name}"
        )
        assert not PARAMETERIZED_DECIMAL_CAST_RE.search(text), (
            f"Incompatible BigQuery parameterized decimal CAST found in {name}"
        )

    # P0-02: Verify BIGNUMERIC intermediate division + single contractual rounding (zero double rounding).
    bridge_sql = rendered["mart_discrepancy_bridge"].lower()
    assert "as bignumeric) / 100 as numeric)" in bridge_sql
    assert "/100.0" not in bridge_sql and "/ 100.0" not in bridge_sql

    cohorts_sql = rendered["mart_cohorts"].lower()
    assert "date_add(" in cohorts_sql
    assert "cast(round(cast(" in cohorts_sql and "as bignumeric) / nullif(cast(" in cohorts_sql

    subs_sql = rendered["stg_subscriptions"].lower()
    assert "as bignumeric) * 12 / nullif(cast(" in subs_sql

    metrics_sql = rendered["mart_metric_values"].lower()
    assert "cast(null as numeric)" in metrics_sql
    # Ensure mart_metric_values does not re-wrap already-rounded ratio values in a second ROUND().
    assert "round(cast(value" not in metrics_sql

    # P0-03: Deletion-aware symmetric EXCEPT DISTINCT must render in fct_opportunity_daily for BOTH arms.
    assert "except distinct" in rendered["fct_opportunity_daily"].lower()
    if expect_optimized:
        assert "except distinct" in rendered["mart_pipeline"].lower()

    return {"models": len(models), "tests": len(tests)}


def compile_bigquery_arms() -> dict[str, dict[str, int]]:
    executable = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    env = os.environ.copy()
    env.update(
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
        PYTHONIOENCODING="utf-8",
        RMP_BQ_RUN_ID="ab12cd",
        RMP_BQ_PHASE="offline_parse",
    )
    results = {}
    with tempfile.TemporaryDirectory(prefix="rmp-bq-parse-") as tmp:
        tmp_path = Path(tmp)
        for arm_name, extra_vars, expect_opt in (
            (
                "arm_a_unoptimized",
                {
                    "bq_optimize_layout": False,
                    "bq_selective_pipeline": False,
                    "bq_keys_table": "`offline.rmp_bq_offline_build._rmp_opportunity_keys`",
                },
                False,
            ),
            (
                "arm_b_optimized_selective",
                {
                    "bq_optimize_layout": True,
                    "bq_selective_pipeline": True,
                    "bq_prior_ingest_seq": 1,
                    "bq_keys_table": "`offline.rmp_bq_offline_build._rmp_opportunity_keys`",
                },
                True,
            ),
        ):
            tdir = tmp_path / arm_name
            ldir = tmp_path / f"{arm_name}_logs"
            cmd = [
                str(executable),
                "--no-use-colors",
                "parse",
                "--project-dir",
                str(ROOT / "bigquery_dbt"),
                "--profiles-dir",
                str(ROOT / "bigquery_dbt"),
                "--target",
                "bigquery",
                "--no-partial-parse",
                "--target-path",
                str(tdir),
                "--log-path",
                str(ldir),
                "--vars",
                json.dumps(extra_vars),
            ]
            proc = subprocess.run(cmd, env=env, capture_output=True, text=True, encoding="utf-8")
            if proc.returncode != 0:
                raise RuntimeError(
                    f"dbt parse failed for {arm_name}:\n{proc.stdout}\n{proc.stderr}"
                )
            results[arm_name] = check_dbt_manifest(tdir, expect_optimized=expect_opt)
    return results


def main() -> int:
    preserved = verify_preserved_repository_files(ROOT)
    parsed = compile_bigquery_arms()
    print(
        canonical(
            {
                "status": "passed",
                "preservation": preserved,
                "bigquery_parse_arms": parsed,
                "cloud_calls_made": 0,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
