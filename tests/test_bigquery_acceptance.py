"""Offline unit tests for BigQuery parity, independent DuckDB oracle, Authorized View/RLS, phase-bound evidence completeness, independent provider job termination, and teardown binding."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import duckdb
import pytest

from revenue_platform.bigquery_acceptance import (
    CAMPAIGN_PRINCIPAL_ROLES,
    EXACT_MONETARY_REFERENCE_SOURCE,
    REQUIRED_NEGATIVE_PROBES,
    REQUIRED_POSITIVE_PROBES,
    REQUIRED_PRUNING_PROBES,
    build_bigquery_scenario_checks,
    build_consumer_publication_statements,
    build_jobs_by_user_telemetry_sql,
    build_opportunity_keys_checkpoint_sql,
    build_pruning_probes,
    compare_model_multisets,
    compute_independent_duckdb_oracle,
    cross_engine_metric_parity,
    derive_exact_cent_duckdb_oracle_metrics,
    evaluate_rbac_and_rls_outcomes,
    evaluate_teardown_audit,
    extract_dbt_run_results_summary,
    multiset_difference_sql,
    reconcile_monetary_cent_reference,
    reconcile_provider_telemetry,
    validate_bigquery_scenario,
    verify_resource_ownership,
)
from revenue_platform.bigquery_controls import (
    ExpenditureLedger,
    GATE3_MAX_EXPENDITURE_CAD,
    build_plan,
    estimate_cost_summary,
)
from revenue_platform.runtime import MODELS, ROOT, canonical, digest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from check_bigquery_preservation import check_query_comment_job_labeling  # noqa: E402
from check_bigquery_teardown import (  # noqa: E402
    audit_provider_job_termination,
    main as check_teardown_cli,
    poll_service_account_absence,
)
from export_bigquery_evidence import REQUIRED_DBT_BUILDS, export_evidence  # noqa: E402
from preflight_bigquery import (  # noqa: E402
    classify_collision_probe,
    evaluate_collision_results,
    evaluate_preflight_readiness,
)
from teardown_bigquery import cancel_and_wait_all_principals  # noqa: E402
from verify_bigquery import (  # noqa: E402
    extract_verified_rls_ddl_evidence,
    poll_provider_telemetry,
    settle_authorized_reader_query,
)


def _valid_provider_observations(recorded_jobs_checked: int = 1) -> dict:
    return {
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
            "recorded_jobs_checked_count": recorded_jobs_checked,
            "recorded_jobs_terminal_count": recorded_jobs_checked,
            "non_terminal_recorded_jobs": [],
        },
    }


def test_multiset_sql_and_keys_checkpoint_sql():
    sql = multiset_difference_sql(
        "rmp-trial-2026", "rmp_bq_a1_build", "rmp_bq_a1_full", "mart_pipeline"
    )
    assert "GROUP BY ALL EXCEPT DISTINCT" in sql
    keys_sql = build_opportunity_keys_checkpoint_sql("rmp-trial-2026", "rmp_bq_a1_opt")
    assert "_rmp_opportunity_keys" in keys_sql
    for col in (
        "event_id",
        "opportunity_id",
        "account_id",
        "created_date",
        "effective_date",
        "stage",
        "amount_cents",
        "origin",
        "ingest_seq",
    ):
        assert col in keys_sql


def test_bigquery_scenario_checks_use_bq_date_diff_and_bignumeric():
    checks = build_bigquery_scenario_checks("rmp-trial-2026", "rmp_bq_a1_raw")
    assert len(checks) == 14
    assert "DATE_DIFF(term_end, event_date, DAY)" in checks["commitment_economics"]
    assert "BIGNUMERIC" in checks["commitment_economics"]
    assert "datediff(" not in checks["commitment_economics"].lower()

    passed = validate_bigquery_scenario(lambda sql: [(0,)], "rmp-trial-2026", "rmp_bq_a1_raw")
    assert all(v == 0 for v in passed.values())

    with pytest.raises(AssertionError, match="source-economic verification failed"):
        validate_bigquery_scenario(lambda sql: [(1,)], "rmp-trial-2026", "rmp_bq_a1_raw")


def test_compare_model_multisets_pass_and_fail_modes():
    def fake_pass(sql: str):
        if "INFORMATION_SCHEMA.COLUMNS" in sql:
            return [("id", "STRING"), ("amount", "NUMERIC")]
        if "diff_groups" in sql:
            return [(0,)]
        return [(42,)]

    report = compare_model_multisets(fake_pass, "rmp-trial-2026", "ds_a", "ds_b", ["mart_pipeline"])
    assert report[0]["exact_multiset_equal"] is True

    def fake_schema_mismatch(sql: str):
        if "ds_a" in sql and "INFORMATION_SCHEMA.COLUMNS" in sql:
            return [("amount", "NUMERIC")]
        if "ds_b" in sql and "INFORMATION_SCHEMA.COLUMNS" in sql:
            return [("amount", "FLOAT64")]
        return [(0,)]

    with pytest.raises(AssertionError, match="schema disagreement"):
        compare_model_multisets(
            fake_schema_mismatch, "rmp-trial-2026", "ds_a", "ds_b", ["mart_discrepancy_bridge"]
        )

    def fake_row_diff(sql: str):
        if "INFORMATION_SCHEMA.COLUMNS" in sql:
            return [("id", "STRING")]
        if "diff_groups" in sql:
            return [(1,)]
        return [(42,)]

    with pytest.raises(AssertionError, match="multiset disagreement"):
        compare_model_multisets(fake_row_diff, "rmp-trial-2026", "ds_a", "ds_b", ["mart_pipeline"])


def test_dml_only_publish_authorized_view_and_jobs_by_user_telemetry():
    stmts = build_consumer_publication_statements(
        "rmp-trial-2026",
        "rmp_bq_a1_opt",
        "rmp_bq_a1_publish",
        regional_sa="rmp-bq-a1-north@rmp-trial-2026.iam.gserviceaccount.com",
        exec_sa="rmp-bq-a1-exec@rmp-trial-2026.iam.gserviceaccount.com",
    )
    assert (
        "TRUNCATE TABLE `rmp-trial-2026.rmp_bq_a1_publish.published_metric_values`"
        in stmts["truncate_published"]
    )
    assert (
        "INSERT INTO `rmp-trial-2026.rmp_bq_a1_publish.published_metric_values`"
        in stmts["insert_published"]
    )
    assert "CREATE OR REPLACE TABLE" not in " ".join(stmts.values())
    assert "CREATE ROW ACCESS POLICY rls_regional_only" in stmts["rls_regional_reader"]
    assert "FILTER USING (region = 'North')" in stmts["rls_regional_reader"]

    probes = build_pruning_probes("rmp-trial-2026", "rmp_bq_a1_opt", "A000200")
    assert len(probes) == 3

    tele_sql = build_jobs_by_user_telemetry_sql(
        "us-central1", "ab12cd", phase="fixture_arm_a_initial"
    )
    assert "`region-us-central1`.INFORMATION_SCHEMA.JOBS_BY_USER" in tele_sql
    assert "l.key = 'phase' AND l.value = 'fixture_arm_a_initial'" in tele_sql
    assert "AS label_run_id" in tele_sql and "AS label_phase" in tele_sql
    assert "shuffle_output_bytes_spilled" in tele_sql


def test_p0_04_dbt_query_comment_job_labeling():
    parsed = check_query_comment_job_labeling()
    assert parsed == {
        "project": "revenue-metrics-platform",
        "run_id": "ab12cd",
        "phase": "arm_a",
        "managed_by": "dbt",
    }
    try:
        from dbt.adapters.bigquery.connections import BigQueryConnectionManager
    except ImportError:
        return
    raw_json = json.dumps(parsed)
    labels = BigQueryConnectionManager._labels_from_query_comment(None, raw_json)
    assert labels["run_id"] == "ab12cd"
    assert labels["phase"] == "arm_a"
    assert labels["managed_by"] == "dbt"


def test_independent_duckdb_oracle_and_self_comparison_rejection(tmp_path):
    oracle = compute_independent_duckdb_oracle("fixture", ROOT / "data", tmp_path)
    assert oracle["oracle_engine"] == "duckdb_untouched_dbt"
    assert len(oracle["metrics"]) == 24

    bq_copy = [dict(r) for r in oracle["metrics"]]
    res = cross_engine_metric_parity(
        bq_copy, oracle["metrics"], oracle_engine="duckdb_untouched_dbt"
    )
    assert res["exact_decimal_parity"] is True

    with pytest.raises(ValueError, match="Self-comparison refused"):
        cross_engine_metric_parity(
            oracle["metrics"], oracle["metrics"], oracle_engine="duckdb_untouched_dbt"
        )
    with pytest.raises(ValueError, match="Independent DuckDB oracle required"):
        cross_engine_metric_parity(bq_copy, oracle["metrics"], oracle_engine="bigquery_self")

    pos = [{"probe": p, "allowed": True} for p in REQUIRED_POSITIVE_PROBES]
    neg = [{"probe": p, "denied": True} for p in REQUIRED_NEGATIVE_PROBES]
    north_rows = [dict(r) for r in oracle["metrics"] if r["region"] == "North"]

    rbac = evaluate_rbac_and_rls_outcomes(
        regional_rows=north_rows,
        exec_rows=bq_copy,
        oracle_rows=oracle["metrics"],
        oracle_engine="duckdb_untouched_dbt",
        positive_probes=pos,
        denied_probes=neg,
        expected_region="North",
    )
    assert rbac["authorized_view_boundary_verified"] is True

    with pytest.raises(AssertionError, match="negative authorization probes"):
        evaluate_rbac_and_rls_outcomes(
            regional_rows=north_rows,
            exec_rows=bq_copy,
            oracle_rows=oracle["metrics"],
            oracle_engine="duckdb_untouched_dbt",
            positive_probes=pos,
            denied_probes=neg[1:],
            expected_region="North",
        )

    with pytest.raises(AssertionError, match="positive authorization probes"):
        evaluate_rbac_and_rls_outcomes(
            regional_rows=north_rows,
            exec_rows=bq_copy,
            oracle_rows=oracle["metrics"],
            oracle_engine="duckdb_untouched_dbt",
            positive_probes=pos[:-1],
            denied_probes=neg,
            expected_region="North",
        )


def test_reconcile_telemetry_and_dbt_run_results_fail_closed(tmp_path):
    with pytest.raises(AssertionError, match="empty"):
        reconcile_provider_telemetry([], ["j1"])
    with pytest.raises(AssertionError, match="missing 1 submitted job IDs"):
        reconcile_provider_telemetry(
            [
                {
                    "job_id": "j1",
                    "job_type": "QUERY",
                    "label_run_id": "ab12cd",
                    "label_phase": "p1",
                    "total_bytes_billed": 100,
                }
            ],
            ["j1", "j2"],
            expected_run_id="ab12cd",
        )
    with pytest.raises(AssertionError, match="run_id label"):
        reconcile_provider_telemetry(
            [
                {
                    "job_id": "j1",
                    "job_type": "QUERY",
                    "label_run_id": "wrong99",
                    "label_phase": "p1",
                    "total_bytes_billed": 100,
                }
            ],
            ["j1"],
            expected_run_id="ab12cd",
        )
    with pytest.raises(AssertionError, match="total_bytes_billed is invalid"):
        reconcile_provider_telemetry(
            [
                {
                    "job_id": "j1",
                    "job_type": "QUERY",
                    "label_run_id": "ab12cd",
                    "label_phase": "p1",
                    "total_bytes_billed": None,
                }
            ],
            ["j1"],
            expected_run_id="ab12cd",
        )

    ok = reconcile_provider_telemetry(
        [
            {
                "job_id": "j1",
                "job_type": "QUERY",
                "label_run_id": "ab12cd",
                "label_phase": "p1",
                "total_bytes_billed": 10485760,
                "total_slot_ms": 50,
                "creation_time": datetime(2026, 12, 25, tzinfo=timezone.utc),
            }
        ],
        ["j1"],
        expected_run_id="ab12cd",
    )
    assert ok["all_recorded_jobs_observed"] is True and ok["query_job_count"] == 1

    rr = {
        "elapsed_time": 4.2,
        "results": [
            *[
                {
                    "unique_id": f"model.pkg.m{i}",
                    "status": "success",
                    "adapter_response": {"job_id": f"jm{i}"},
                }
                for i in range(15)
            ],
            *[
                {
                    "unique_id": f"test.pkg.t{i}",
                    "status": "pass",
                    "adapter_response": {"job_id": f"jt{i}"},
                }
                for i in range(30)
            ],
        ],
    }
    (tmp_path / "run_results.json").write_text(canonical(rr), encoding="utf-8")
    summary = extract_dbt_run_results_summary(tmp_path)
    assert summary["execution_outcome"] == "passed"
    assert (
        summary["models_passed"] == 15
        and summary["tests_passed"] == 30
        and len(summary["dbt_job_ids"]) == 45
    )
    assert len(summary["node_job_bindings"]) == 45

    rr["results"].pop()
    (tmp_path / "run_results.json").write_text(canonical(rr), encoding="utf-8")
    with pytest.raises(AssertionError, match="Incomplete or failing dbt build"):
        extract_dbt_run_results_summary(tmp_path)


def test_blocker2_rejects_missing_dbt_job_ids_and_distinguishes_legitimate_non_query_ops(tmp_path):
    """Blocker 2 regression: reject any dbt node missing adapter_response.job_id; distinguish LOAD vs missing QUERY billing."""
    rr = {
        "elapsed_time": 3.0,
        "results": [
            *[
                {
                    "unique_id": f"model.pkg.m{i}",
                    "status": "success",
                    "adapter_response": {"job_id": f"jm{i}"},
                }
                for i in range(15)
            ],
            *[
                {
                    "unique_id": f"test.pkg.t{i}",
                    "status": "pass",
                    "adapter_response": {"job_id": f"jt{i}"},
                }
                for i in range(29)
            ],
            # 30th test node missing job_id MUST be rejected!
            {"unique_id": "test.pkg.t29", "status": "pass", "adapter_response": {}},
        ],
    }
    (tmp_path / "run_results.json").write_text(canonical(rr), encoding="utf-8")
    with pytest.raises(AssertionError, match="Missing BigQuery job_id on 1 dbt node"):
        extract_dbt_run_results_summary(tmp_path)

    # Legitimate BigQuery LOAD job (`job_type == "LOAD"`) with total_bytes_billed=None is explicitly accepted & counted.
    ok = reconcile_provider_telemetry(
        [
            {
                "job_id": "load-1",
                "job_type": "LOAD",
                "label_run_id": "ab12cd",
                "label_phase": "fixture_load",
                "total_bytes_billed": None,
            },
            {
                "job_id": "q-1",
                "job_type": "QUERY",
                "label_run_id": "ab12cd",
                "label_phase": "fixture_checks",
                "total_bytes_billed": 10_485_760,
            },
        ],
        ["load-1", "q-1"],
        expected_run_id="ab12cd",
    )
    assert ok["non_query_load_job_count"] == 1 and ok["query_job_count"] == 1

    # Missing label_run_id (None) or missing label_phase or duplicate job_id MUST fail closed!
    with pytest.raises(AssertionError, match="run_id label"):
        reconcile_provider_telemetry(
            [
                {
                    "job_id": "q-1",
                    "job_type": "QUERY",
                    "label_run_id": None,
                    "label_phase": "p1",
                    "total_bytes_billed": 0,
                }
            ],
            ["q-1"],
            expected_run_id="ab12cd",
        )
    with pytest.raises(AssertionError, match="missing required label_phase"):
        reconcile_provider_telemetry(
            [
                {
                    "job_id": "q-1",
                    "job_type": "QUERY",
                    "label_run_id": "ab12cd",
                    "label_phase": "",
                    "total_bytes_billed": 0,
                }
            ],
            ["q-1"],
            expected_run_id="ab12cd",
        )
    with pytest.raises(AssertionError, match="Duplicate telemetry row"):
        reconcile_provider_telemetry(
            [
                {
                    "job_id": "q-1",
                    "job_type": "QUERY",
                    "label_run_id": "ab12cd",
                    "label_phase": "p1",
                    "total_bytes_billed": 0,
                },
                {
                    "job_id": "q-1",
                    "job_type": "QUERY",
                    "label_run_id": "ab12cd",
                    "label_phase": "p1",
                    "total_bytes_billed": 0,
                },
            ],
            ["q-1"],
            expected_run_id="ab12cd",
        )


def test_preflight_rejects_ambiguous_collisions_and_permission_denied_masquerading_as_absence():
    assert classify_collision_probe({"returncode": 0, "stdout": "exists", "stderr": ""}) == "EXISTS"
    assert (
        classify_collision_probe(
            {"returncode": 1, "stdout": "", "stderr": "Not found: Dataset foo"}
        )
        == "ABSENT"
    )
    assert (
        classify_collision_probe(
            {
                "returncode": 1,
                "stdout": "",
                "stderr": "ERROR: (gcloud.iam.service-accounts.describe) NOT_FOUND: Unknown service account.",
            }
        )
        == "ABSENT"
    )
    assert (
        classify_collision_probe({"returncode": 1, "stdout": "", "stderr": "PERMISSION_DENIED"})
        == "AMBIGUOUS"
    )
    assert (
        classify_collision_probe(
            {
                "returncode": 1,
                "stdout": "",
                "stderr": "Access denied: resource does not exist or you do not have permission",
            }
        )
        == "AMBIGUOUS"
    )
    assert (
        classify_collision_probe(
            {"returncode": 1, "stdout": "", "stderr": "403 Forbidden: Dataset not found"}
        )
        == "AMBIGUOUS"
    )
    assert (
        classify_collision_probe(
            {"returncode": 1, "stdout": "", "stderr": "ERROR: Reauthentication failed; not found"}
        )
        == "AMBIGUOUS"
    )
    assert (
        classify_collision_probe({"returncode": 124, "stdout": "", "stderr": "command_timed_out"})
        == "AMBIGUOUS"
    )
    assert (
        classify_collision_probe(
            {"returncode": 127, "stdout": "", "stderr": "executable_not_found"}
        )
        == "AMBIGUOUS"
    )

    all_absent_ds = {k: "ABSENT" for k in ("raw", "build", "opt", "full", "publish", "consumer")}
    all_absent_sa = {k: "ABSENT" for k in CAMPAIGN_PRINCIPAL_ROLES}
    clean = evaluate_collision_results(
        all_absent_ds, "ABSENT", all_absent_sa, custom_role_state="ABSENT"
    )
    assert clean["collision_free"] is True

    ambig_ds = {**all_absent_ds, "publish": "AMBIGUOUS"}
    ambig = evaluate_collision_results(
        ambig_ds, "ABSENT", all_absent_sa, custom_role_state="ABSENT"
    )
    assert ambig["collision_free"] is False and ambig["ambiguous_count"] == 1

    ambig_role = evaluate_collision_results(
        all_absent_ds, "ABSENT", all_absent_sa, custom_role_state="AMBIGUOUS"
    )
    assert ambig_role["collision_free"] is False and ambig_role["ambiguous_count"] == 1

    ready = evaluate_preflight_readiness(
        {
            "executed": True,
            "project_state": "ACTIVE",
            "billing_enabled": True,
            "missing_required_apis": [],
            "collisions": clean,
            "owner_trial_credit_confirmed": False,
        }
    )
    assert ready["preflight_passed"] is False
    assert "owner_free_trial_credit_balance_pending_console_verification" in ready["blockers"]
    assert "missing_approved_plan_sha256_binding" in ready["blockers"]


def test_p0_06_resource_ownership_and_per_principal_job_cancellation():
    expected_labels = {
        "project": "revenue-metrics-platform",
        "run_id": "ab12cd",
        "managed_by": "terraform",
        "ephemeral": "true",
    }
    ok = verify_resource_ownership(
        "dataset",
        "rmp_bq_ab12cd_raw",
        observed_labels=expected_labels,
        observed_location="us-central1",
        expected_labels=expected_labels,
        expected_location="us-central1",
    )
    assert ok["ownership_verified"] is True

    with pytest.raises(PermissionError, match="ownership label mismatch"):
        verify_resource_ownership(
            "bucket",
            "rmp-bq-ab12cd-stage",
            observed_labels={**expected_labels, "run_id": "other99"},
            observed_location="us-central1",
            expected_labels=expected_labels,
            expected_location="us-central1",
        )
    with pytest.raises(PermissionError, match="location"):
        verify_resource_ownership(
            "dataset",
            "rmp_bq_ab12cd_raw",
            observed_labels=expected_labels,
            observed_location="US",
            expected_labels=expected_labels,
            expected_location="us-central1",
        )

    class _FakeBQClient:
        def __init__(self, initial_jobs):
            self.jobs = list(initial_jobs)
            self.cancelled = []

        def list_jobs(self, state_filter=None):
            return [j for j in self.jobs if state_filter == "RUNNING"]

        def cancel_job(self, job_id):
            self.cancelled.append(job_id)
            self.jobs = [j for j in self.jobs if j.job_id != job_id]

    clients = {
        "loader": _FakeBQClient([SimpleNamespace(job_id="jl1", labels={"run_id": "ab12cd"})]),
        "builder": _FakeBQClient(
            [
                SimpleNamespace(job_id="jb1", labels={"run_id": "ab12cd"}),
                SimpleNamespace(job_id="jb_other", labels={"run_id": "zz99"}),
            ]
        ),
        "regional_reader": _FakeBQClient([]),
        "exec_reader": _FakeBQClient([SimpleNamespace(job_id="je1", labels={"run_id": "ab12cd"})]),
    }
    rem = cancel_and_wait_all_principals(clients, "ab12cd", timeout_seconds=1.0, poll_interval=0.01)
    assert rem == {r: 0 for r in CAMPAIGN_PRINCIPAL_ROLES}
    assert clients["loader"].cancelled == ["jl1"]
    assert clients["builder"].cancelled == ["jb1"]
    assert clients["exec_reader"].cancelled == ["je1"]
    assert len(clients["builder"].jobs) == 1

    incomplete = cancel_and_wait_all_principals(
        {"loader": _FakeBQClient([]), "builder": _FakeBQClient([])},
        "ab12cd",
        timeout_seconds=0.02,
        poll_interval=0.01,
    )
    assert incomplete["regional_reader"] == -1 and incomplete["exec_reader"] == -1
    with pytest.raises(AssertionError, match="Incomplete teardown"):
        evaluate_teardown_audit(
            dataset_checks={
                k: True for k in ("raw", "build", "opt", "full", "publish", "consumer")
            },
            bucket_absent=True,
            service_account_checks={k: True for k in CAMPAIGN_PRINCIPAL_ROLES},
            custom_role_deleted=True,
            jobs_terminated_by_principal=incomplete,
            provider_observations=_valid_provider_observations(0),
        )


def test_blocker3_independent_provider_job_termination_audit_and_no_caller_override(tmp_path):
    """Blocker 3 regression: independently establish job termination via provider BigQuery API; reject caller-supplied zeroes."""
    sa_emails = {
        "loader": "rmp-bq-ab12cd-loader@p.iam.gserviceaccount.com",
        "builder": "rmp-bq-ab12cd-builder@p.iam.gserviceaccount.com",
        "regional_reader": "rmp-bq-ab12cd-north@p.iam.gserviceaccount.com",
        "exec_reader": "rmp-bq-ab12cd-exec@p.iam.gserviceaccount.com",
    }

    # 1. check_bigquery_teardown.py CLI rejects legacy --jobs-terminated-json override.
    with pytest.raises(SystemExit) as exc:
        check_teardown_cli(
            [
                "--plan",
                str(tmp_path / "p.json"),
                "--output",
                str(tmp_path / "td.json"),
                "--jobs-terminated-json",
                '{"loader":0,"builder":0,"regional_reader":0,"exec_reader":0}',
            ]
        )
    assert exc.value.code == 2

    # 2. Clean provider scan (0 active campaign jobs, all recorded jobs DONE).
    class _ProviderClean:
        def list_jobs(self, all_users=False, state_filter=None):
            assert all_users is True
            # Unrelated job in project is ignored.
            return [
                SimpleNamespace(
                    job_id="other",
                    labels={"run_id": "other99"},
                    user_email="other@p.iam.gserviceaccount.com",
                )
            ]

        def get_job(self, jid, location=None):
            return SimpleNamespace(job_id=jid, state="DONE")

    by_role, obs = audit_provider_job_termination(
        _ProviderClean(),
        run_id="ab12cd",
        location="us-central1",
        sa_emails_by_role=sa_emails,
        recorded_job_ids=["j1", "j2"],
    )
    assert by_role == {r: 0 for r in CAMPAIGN_PRINCIPAL_ROLES}
    assert obs["probe_source"] == "provider_bigquery_api"
    assert obs["recorded_jobs_checked_count"] == 2 and obs["non_terminal_recorded_jobs"] == []

    # 3. Provider detects an active RUNNING job for builder -> fails closed in evaluate_teardown_audit!
    class _ProviderActiveJob:
        def list_jobs(self, all_users=False, state_filter=None):
            if state_filter == "RUNNING":
                return [
                    SimpleNamespace(
                        job_id="still-running",
                        labels={"run_id": "ab12cd"},
                        user_email=sa_emails["builder"],
                    )
                ]
            return []

        def get_job(self, jid, location=None):
            return SimpleNamespace(
                job_id=jid, state="RUNNING" if jid == "still-running" else "DONE"
            )

    by_role_act, obs_act = audit_provider_job_termination(
        _ProviderActiveJob(),
        run_id="ab12cd",
        location="us-central1",
        sa_emails_by_role=sa_emails,
        recorded_job_ids=["still-running"],
    )
    assert by_role_act["builder"] == 1 and obs_act["active_campaign_jobs_observed"] == 1
    assert obs_act["non_terminal_recorded_jobs"] == [
        {"job_id": "still-running", "state": "RUNNING"}
    ]
    with pytest.raises(AssertionError, match="active campaign jobs remaining"):
        evaluate_teardown_audit(
            dataset_checks={
                k: True for k in ("raw", "build", "opt", "full", "publish", "consumer")
            },
            bucket_absent=True,
            service_account_checks={k: True for k in CAMPAIGN_PRINCIPAL_ROLES},
            custom_role_deleted=True,
            jobs_terminated_by_principal=by_role_act,
            provider_observations={**_valid_provider_observations(1), "job_termination": obs_act},
            expected_recorded_job_count=1,
        )

    # 4. Provider 403 Forbidden during list_jobs raises PermissionError (never treated as 0 active jobs).
    class _ProviderDenied:
        def list_jobs(self, all_users=False, state_filter=None):
            raise RuntimeError("403 Forbidden: permission denied")

    with pytest.raises(PermissionError, match="Permission denied listing provider"):
        audit_provider_job_termination(
            _ProviderDenied(),
            run_id="ab12cd",
            location="us-central1",
            sa_emails_by_role=sa_emails,
            recorded_job_ids=["j1"],
        )


def _build_valid_export_fixture(tmp_path: Path):
    """Build a strictly valid, phase-bound, job-disjoint, provider-observed export fixture."""
    plan_env = build_plan("rmp-secret-99", "ab12cd", profiles=("fixture",))
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(canonical(plan_env), encoding="utf-8")
    proj_hash = hashlib.sha256(b"rmp-secret-99").hexdigest()[:16]

    ledger = ExpenditureLedger(tmp_path / "shared-ledger.json", project_id="rmp-secret-99")
    limits = plan_env["plan"]["limits"]
    ledger.register_run(
        run_id="ab12cd",
        plan_sha256=plan_env["plan_sha256"],
        gate=plan_env["plan"]["gate"],
        approved_budget_cad=Decimal(limits["approved_budget_cad"]),
        non_query_reserve_cad=Decimal(limits["non_query_reserve_cad"]),
        derived_query_bytes_allowance=int(limits["derived_query_bytes_allowance"]),
    )

    telemetry_rows: list[dict] = [
        # Legitimate non-query BigQuery LOAD job (zero query bytes billed).
        {
            "job_id": "load-fixture-01",
            "job_type": "LOAD",
            "label_run_id": "ab12cd",
            "label_phase": "fixture_load",
            "project": "rmp-secret-99",
            "total_bytes_billed": None,
        }
    ]
    recorded_job_ids: list[str] = ["load-fixture-01"]
    total_billed = 0

    # Unique per-phase dbt builds with 45 node_job_bindings & distinct job IDs + settled phase reservations.
    builds: dict[str, dict] = {}
    for b_idx, bname in enumerate(REQUIRED_DBT_BUILDS):
        phase_name = f"fixture_{bname}"
        res_id = f"{phase_name}_job_0001"
        jid = f"dbt-{bname}-job-{b_idx:02d}"
        billed = 10_485_760
        total_billed += billed
        ledger.reserve(
            res_id,
            run_id="ab12cd",
            phase=phase_name,
            principal="builder",
            job_kind="dbt_query",
            reserved_bytes=50_000_000,
        )
        ledger.settle_succeeded(
            res_id, actual_bytes_billed=billed, job_ids=[jid], expected_job_ids=[jid]
        )
        telemetry_rows.append(
            {
                "job_id": jid,
                "job_type": "QUERY",
                "label_run_id": "ab12cd",
                "label_phase": phase_name,
                "project": "rmp-secret-99",
                "total_bytes_billed": billed,
            }
        )
        recorded_job_ids.append(jid)
        bindings = [
            *[
                {
                    "unique_id": f"model.pkg.m{i}",
                    "resource_type": "model",
                    "status": "success",
                    "job_id": jid,
                }
                for i in range(15)
            ],
            *[
                {
                    "unique_id": f"test.pkg.t{i}",
                    "resource_type": "test",
                    "status": "pass",
                    "job_id": jid,
                }
                for i in range(30)
            ],
        ]
        builds[bname] = {
            "phase": phase_name,
            "execution_outcome": "passed",
            "models_passed": 15,
            "tests_passed": 30,
            "reservation_ids": [res_id],
            "node_job_bindings": bindings,
            "dbt_job_ids": [jid],
            "provider_job_ids": [jid],
            "provider_bytes_billed": billed,
        }

    # Unique pruning probe jobs across both arms (6 distinct jobs, disjoint from dbt builds).
    pruning: dict[str, dict] = {}
    p_seq = 0
    for arm_name in ("unoptimized", "optimized"):
        pruning[arm_name] = {}
        for probe_name in REQUIRED_PRUNING_PROBES:
            p_seq += 1
            pjid = f"prune-{arm_name}-{p_seq:02d}"
            prid = f"prune_fixture_{arm_name}_{p_seq:02d}"
            billed = 10_485_760
            total_billed += billed
            ledger.reserve(
                prid,
                run_id="ab12cd",
                phase="fixture_pruning",
                principal="builder",
                job_kind="pruning_probe",
                reserved_bytes=50_000_000,
            )
            ledger.settle_succeeded(
                prid, actual_bytes_billed=billed, job_ids=[pjid], expected_job_ids=[pjid]
            )
            telemetry_rows.append(
                {
                    "job_id": pjid,
                    "job_type": "QUERY",
                    "label_run_id": "ab12cd",
                    "label_phase": "fixture_pruning",
                    "project": "rmp-secret-99",
                    "total_bytes_billed": billed,
                }
            )
            recorded_job_ids.append(pjid)
            pruning[arm_name][probe_name] = {"job_id": pjid, "total_bytes_billed": billed}

    valid_ledger = ledger.snapshot()
    valid_intent = {
        "plan_sha256": plan_env["plan_sha256"],
        "project_hash": proj_hash,
        "run_id": "ab12cd",
        "status": "completed",
        "recorded_job_ids": sorted(set(recorded_job_ids)),
    }
    intent_sha = digest(valid_intent)

    td_summary = evaluate_teardown_audit(
        dataset_checks={k: True for k in ("raw", "build", "opt", "full", "publish", "consumer")},
        bucket_absent=True,
        service_account_checks={k: True for k in CAMPAIGN_PRINCIPAL_ROLES},
        custom_role_deleted=True,
        jobs_terminated_by_principal={k: 0 for k in CAMPAIGN_PRINCIPAL_ROLES},
        provider_observations=_valid_provider_observations(len(set(recorded_job_ids))),
        expected_recorded_job_count=len(set(recorded_job_ids)),
    )
    td_body = {
        "plan_sha256": plan_env["plan_sha256"],
        "run_id": "ab12cd",
        "project_hash": proj_hash,
        "run_intent_sha256": intent_sha,
        **td_summary,
    }
    td = {"teardown_audit_sha256": digest(td_body), **td_body}
    td_path = tmp_path / "teardown.json"
    td_path.write_text(canonical(td), encoding="utf-8")

    parity = [
        {"model": m, "exact_multiset_equal": True, "column_contract_equal": True} for m in MODELS
    ]
    valid_acceptance = {
        "status": "passed",
        "plan_sha256": plan_env["plan_sha256"],
        "run_id": "ab12cd",
        "source_sha256": plan_env["plan"]["source_sha256"],
        "profiles_executed": ["fixture"],
        "recorded_job_ids": sorted(set(recorded_job_ids)),
        "cost_summary": estimate_cost_summary(
            total_billed, approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD
        ),
        "profiles": {
            "fixture": {
                "dbt_builds": builds,
                "non_query_operations": [
                    {
                        "operation_kind": "gcs_upload",
                        "phase": "fixture_load",
                        "principal": "loader",
                        "blob": "fixture/accounts.csv",
                        "bytes": 100,
                        "outcome": "succeeded",
                    },
                    {
                        "operation_kind": "bq_load_job",
                        "phase": "fixture_load",
                        "principal": "loader",
                        "table": "accounts",
                        "job_id": "load-fixture-01",
                        "outcome": "succeeded",
                    },
                    {
                        "operation_kind": "gcs_denied_probe",
                        "phase": "fixture_neg_auth",
                        "principal": "builder",
                        "probe": "builder_gcs_staging_read",
                        "error_type": "Forbidden",
                        "outcome": "denied",
                    },
                ],
                "arm_a_parity": parity,
                "arm_b_parity": parity,
                "pruning_comparison": pruning,
                "cross_engine_oracle": {
                    "oracle_engine": "duckdb_untouched_dbt",
                    "exact_decimal_parity": True,
                },
                "rbac_and_rls": {
                    "rbac_and_rls_passed": True,
                    "authorized_view_boundary_verified": True,
                    "positive_probes": [
                        {"probe": p, "allowed": True} for p in REQUIRED_POSITIVE_PROBES
                    ],
                    "negative_probes": [
                        {"probe": p, "denied": True} for p in REQUIRED_NEGATIVE_PROBES
                    ],
                },
            }
        },
    }
    return plan_path, td_path, valid_acceptance, telemetry_rows, valid_ledger, valid_intent, td


def test_exporter_rejects_incomplete_or_unbound_evidence_and_exports_valid(tmp_path):
    plan_path, td_path, acc, tele, ledger, intent, _ = _build_valid_export_fixture(tmp_path)

    with pytest.raises(AssertionError, match="Incomplete teardown inventory"):
        evaluate_teardown_audit(
            dataset_checks={k: True for k in ("raw", "build", "opt", "full", "consumer")},
            bucket_absent=True,
            service_account_checks={k: True for k in CAMPAIGN_PRINCIPAL_ROLES},
            custom_role_deleted=True,
            jobs_terminated_by_principal={k: 0 for k in CAMPAIGN_PRINCIPAL_ROLES},
            provider_observations=_valid_provider_observations(0),
        )
    with pytest.raises(AssertionError, match="custom_role_deleted=False"):
        evaluate_teardown_audit(
            dataset_checks={
                k: True for k in ("raw", "build", "opt", "full", "publish", "consumer")
            },
            bucket_absent=True,
            service_account_checks={k: True for k in CAMPAIGN_PRINCIPAL_ROLES},
            custom_role_deleted=False,
            jobs_terminated_by_principal={k: 0 for k in CAMPAIGN_PRINCIPAL_ROLES},
            provider_observations=_valid_provider_observations(0),
        )

    private_dir = tmp_path / "private"
    private_dir.mkdir()
    (private_dir / "acceptance.json").write_text(canonical(acc), encoding="utf-8")
    (private_dir / "jobs-telemetry.json").write_text(canonical(tele), encoding="utf-8")
    (private_dir / "expenditure-ledger.json").write_text(canonical(ledger), encoding="utf-8")
    (private_dir / "run-intent.json").write_text(canonical(intent), encoding="utf-8")

    out_dir = tmp_path / "exported"
    summary = export_evidence(plan_path, private_dir, td_path, out_dir, project_id="rmp-secret-99")
    assert summary["status"] == "exported"
    assert "rmp-secret-99" not in (out_dir / "acceptance.json").read_text(encoding="utf-8")
    assert set(
        json.loads((out_dir / "artifact-sha256.json").read_text(encoding="utf-8"))["files"]
    ) == {
        "acceptance.json",
        "jobs-telemetry.json",
        "expenditure-ledger.json",
        "teardown-audit.json",
    }

    with pytest.raises(FileExistsError):
        export_evidence(plan_path, private_dir, td_path, out_dir, project_id="rmp-secret-99")


def test_p0_05_exporter_rejects_contradictory_evidence(tmp_path):
    """P0-05 + Blockers 2 & 3 regression: reject contradictions, job reuse, missing bindings, and unobserved teardown."""
    plan_path, td_path, base_acc, base_tele, base_ledger, base_intent, base_td = (
        _build_valid_export_fixture(tmp_path)
    )

    def _run_case(
        name: str, *, acc=None, tele=None, ledger=None, intent=None, td=None, omit_intent=False
    ):
        pdir = tmp_path / f"priv_{name}"
        pdir.mkdir()
        (pdir / "acceptance.json").write_text(
            canonical(acc if acc is not None else base_acc), encoding="utf-8"
        )
        (pdir / "jobs-telemetry.json").write_text(
            canonical(tele if tele is not None else base_tele), encoding="utf-8"
        )
        (pdir / "expenditure-ledger.json").write_text(
            canonical(ledger if ledger is not None else base_ledger), encoding="utf-8"
        )
        if not omit_intent:
            (pdir / "run-intent.json").write_text(
                canonical(intent if intent is not None else base_intent), encoding="utf-8"
            )
        tpath = td_path
        if td is not None:
            tpath = tmp_path / f"td_{name}.json"
            tpath.write_text(canonical(td), encoding="utf-8")
        return export_evidence(
            plan_path, pdir, tpath, tmp_path / f"out_{name}", project_id="rmp-secret-99"
        )

    # 1. Empty telemetry rejected.
    with pytest.raises(AssertionError, match="empty"):
        _run_case("empty_tele", tele=[])

    # 2. Halted ledger rejected.
    with pytest.raises(ValueError, match="halted"):
        _run_case("halted", ledger={**base_ledger, "ledger_halted": True})

    # 3. Unsettled active reservations rejected.
    with pytest.raises(ValueError, match="active_reservations"):
        _run_case(
            "unsettled",
            ledger={
                **base_ledger,
                "active_reservations": {"r1": {"effective_reserved_bytes": 100}},
            },
        )

    # 4. Contradictory committed_query_bytes != sum(settled_entries) rejected.
    with pytest.raises(ValueError, match="committed_query_bytes"):
        _run_case("bad_sum", ledger={**base_ledger, "committed_query_bytes": 999})

    # 5. Telemetry billed > ledger settled bytes rejected.
    inflated_tele = [
        {**base_tele[0]},
        {**base_tele[1], "total_bytes_billed": 500_000_000},
        *base_tele[2:],
    ]
    with pytest.raises(ValueError, match="Contradictory spend"):
        _run_case("tele_gt_ledger", tele=inflated_tele)

    # 6. Falsely claiming within_budget=True when recomputed spend exceeds Gate 3 CA$1.00 rejected.
    over_bytes = 200 * 1024**3
    fake_settled = [
        {**base_ledger["settled_entries"][0], "charged_bytes": over_bytes},
        *base_ledger["settled_entries"][1:],
    ]
    total_over = sum(int(e["charged_bytes"]) for e in fake_settled)
    with pytest.raises(ValueError, match="exceeds approved budget"):
        _run_case(
            "over_g3_budget",
            ledger={
                **base_ledger,
                "committed_query_bytes": total_over,
                "settled_entries": fake_settled,
                "within_budget": True,
            },
        )

    # 7. Contradictory ledger total_exposed_cad rejected.
    with pytest.raises(ValueError, match="Contradictory ledger total_exposed_cad"):
        _run_case("tampered_cad", ledger={**base_ledger, "total_exposed_cad": "0.0100"})

    # 8. Job ID present in run-intent missing from jobs-telemetry rejected.
    bad_intent = {
        **base_intent,
        "recorded_job_ids": [*base_intent["recorded_job_ids"], "job-orphan"],
    }
    td_rebound = {k: v for k, v in base_td.items() if k != "teardown_audit_sha256"}
    td_rebound["run_intent_sha256"] = digest(bad_intent)
    td_rebound["provider_observations"] = _valid_provider_observations(
        len(bad_intent["recorded_job_ids"])
    )
    td_rebound = {"teardown_audit_sha256": digest(td_rebound), **td_rebound}
    with pytest.raises(AssertionError, match="missing 1 submitted job IDs"):
        _run_case("missing_intent_job", intent=bad_intent, td=td_rebound)

    # 9. Interrupted run-intent or omitted run-intent rejected.
    with pytest.raises(ValueError, match="run-intent.json status"):
        _run_case("interrupted_intent", intent={**base_intent, "status": "interrupted"})
    with pytest.raises(ValueError, match="Missing required run-intent.json"):
        _run_case("missing_intent", omit_intent=True)

    # 10. Mismatched run_id in acceptance rejected.
    with pytest.raises(ValueError, match="run_id"):
        _run_case("wrong_run_id", acc={**base_acc, "run_id": "zz99zz"})

    # 11. Contradictory acceptance cost_summary rejected.
    with pytest.raises(ValueError, match="cost_summary.total_bytes_billed"):
        _run_case(
            "bad_cost_summary",
            acc={**base_acc, "cost_summary": {**base_acc["cost_summary"], "total_bytes_billed": 1}},
        )

    # 12. Blocker 2: Reusing the same provider job across unrelated dbt phases MUST be rejected!
    reused_acc = json.loads(canonical(base_acc))
    arm_a_jid = reused_acc["profiles"]["fixture"]["dbt_builds"]["arm_a_initial"][
        "provider_job_ids"
    ][0]
    reused_acc["profiles"]["fixture"]["dbt_builds"]["arm_b_initial"]["dbt_job_ids"] = [arm_a_jid]
    reused_acc["profiles"]["fixture"]["dbt_builds"]["arm_b_initial"]["provider_job_ids"] = [
        arm_a_jid
    ]
    reused_acc["profiles"]["fixture"]["dbt_builds"]["arm_b_initial"]["node_job_bindings"] = [
        {**nb, "job_id": arm_a_jid}
        for nb in reused_acc["profiles"]["fixture"]["dbt_builds"]["arm_b_initial"][
            "node_job_bindings"
        ]
    ]
    reused_ledger = json.loads(canonical(base_ledger))
    for e in reused_ledger["settled_entries"]:
        if e["phase"] == "fixture_arm_b_initial":
            e["job_ids"] = [arm_a_jid]
    with pytest.raises(ValueError, match="reused across unrelated"):
        _run_case("job_reuse_dbt", acc=reused_acc, ledger=reused_ledger)

    # 13. Blocker 2: Reusing a dbt build job ID inside pruning_comparison MUST be rejected!
    reused_prune_acc = json.loads(canonical(base_acc))
    reused_prune_acc["profiles"]["fixture"]["pruning_comparison"]["unoptimized"][
        "period_end_pipeline_snapshot"
    ]["job_id"] = arm_a_jid
    with pytest.raises(ValueError, match="reused across unrelated scopes"):
        _run_case("job_reuse_pruning", acc=reused_prune_acc)

    # 14. Blocker 2: Missing reservation_ids or incomplete node_job_bindings MUST be rejected!
    no_res_acc = json.loads(canonical(base_acc))
    no_res_acc["profiles"]["fixture"]["dbt_builds"]["arm_a_initial"]["reservation_ids"] = []
    with pytest.raises(ValueError, match="missing bound ledger reservation_ids"):
        _run_case("missing_res_ids", acc=no_res_acc)

    bad_nodes_acc = json.loads(canonical(base_acc))
    bad_nodes_acc["profiles"]["fixture"]["dbt_builds"]["arm_a_initial"]["node_job_bindings"].pop()
    with pytest.raises(ValueError, match="must bind all 15 models and 30 tests"):
        _run_case("missing_node_binding", acc=bad_nodes_acc)

    # 15. Blocker 2: Unrecognized non_query_operation kind or LOAD pointing to QUERY rejected!
    bad_nq_acc = json.loads(canonical(base_acc))
    bad_nq_acc["profiles"]["fixture"]["non_query_operations"].append(
        {"operation_kind": "unverified_mystery_op"}
    )
    with pytest.raises(ValueError, match="Unrecognized non_query_operation"):
        _run_case("bad_nq_op", acc=bad_nq_acc)

    # 16. Blocker 3: Tampered teardown_audit_sha256, mismatched run_intent_sha256, or forged caller-only provider_observations rejected!
    with pytest.raises(ValueError, match="teardown_audit_sha256"):
        _run_case("tampered_td_sha", td={**base_td, "teardown_audit_sha256": "0" * 64})

    td_wrong_intent = {k: v for k, v in base_td.items() if k != "teardown_audit_sha256"}
    td_wrong_intent["run_intent_sha256"] = "f" * 64
    td_wrong_intent = {"teardown_audit_sha256": digest(td_wrong_intent), **td_wrong_intent}
    with pytest.raises(ValueError, match="run_intent_sha256 contradicts"):
        _run_case("wrong_td_intent", td=td_wrong_intent)

    td_caller_claim = {k: v for k, v in base_td.items() if k != "teardown_audit_sha256"}
    td_caller_claim["provider_observations"] = {
        **base_td["provider_observations"],
        "job_termination": {
            **base_td["provider_observations"]["job_termination"],
            "probe_source": "caller_supplied_json",
        },
    }
    td_caller_claim = {"teardown_audit_sha256": digest(td_caller_claim), **td_caller_claim}
    with pytest.raises(AssertionError, match="BigQuery provider API"):
        _run_case("caller_supplied_td", td=td_caller_claim)


def test_eventual_consistency_telemetry_polling_delayed_missing_contradictory_and_budget_exhaustion(
    tmp_path,
):
    """Targeted regression tests for bounded JOBS_BY_USER telemetry polling and budget enforcement."""
    from revenue_platform.bigquery_controls import BudgetExceededError, derive_budget_envelope

    env = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))

    def _new_ledger(name: str, allowance: int | None = None) -> ExpenditureLedger:
        led = ExpenditureLedger(tmp_path / f"{name}.json", project_id="rmp-trial-2026")
        led.register_run(
            run_id="g3fix02",
            plan_sha256="a" * 64,
            gate="gate_3_fixture_smoke",
            approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
            non_query_reserve_cad=Decimal("0.10"),
            derived_query_bytes_allowance=allowance or int(env["derived_query_bytes_allowance"]),
        )
        return led

    # 1. Delayed metadata: Poll 1 has partial jobs + None billing; Poll 2 completes cleanly under ledger.
    l_delay = _new_ledger("delay")
    sleeps: list[float] = []

    def _fetch_delayed(attempt: int):
        res_id = f"tele_a{attempt}"
        l_delay.reserve(
            res_id,
            run_id="g3fix02",
            phase="telemetry_p1",
            principal="builder",
            job_kind="telemetry_query",
            reserved_bytes=10_000_000,
            halt_on_breach=True,
        )
        l_delay.settle_succeeded(
            res_id,
            actual_bytes_billed=0,
            job_ids=[f"tj-{attempt}"],
            expected_job_ids=[f"tj-{attempt}"],
        )
        if attempt == 1:
            return [
                {
                    "job_id": "j1",
                    "job_type": "QUERY",
                    "state": "DONE",
                    "label_run_id": "g3fix02",
                    "label_phase": "p1",
                    "total_bytes_billed": None,
                }
            ]
        return [
            {
                "job_id": "j1",
                "job_type": "QUERY",
                "state": "DONE",
                "label_run_id": "g3fix02",
                "label_phase": "p1",
                "total_bytes_billed": 10_485_760,
            },
            {
                "job_id": "j2",
                "job_type": "QUERY",
                "state": "DONE",
                "label_run_id": "g3fix02",
                "label_phase": "p1",
                "total_bytes_billed": 20_971_520,
            },
        ]

    rows, attempts = poll_provider_telemetry(
        _fetch_delayed,
        expected_run_id="g3fix02",
        expected_job_ids={"j1", "j2"},
        ledger=l_delay,
        expected_phase="p1",
        expected_bytes_by_job_id={"j1": 10_485_760, "j2": 20_971_520},
        initial_delay_seconds=5.0,
        max_attempts=3,
        poll_interval_seconds=4.0,
        timeout_seconds=30.0,
        sleep_fn=sleeps.append,
        monotonic_fn=lambda: 0.0,
    )
    assert attempts == 2 and len(rows) == 2 and sleeps == [5.0, 4.0]
    assert len(l_delay.snapshot()["settled_entries"]) == 2
    assert l_delay.snapshot()["ledger_halted"] is False

    # 2. Permanent absence of required telemetry: exhausts max_attempts, fails closed, and halts ledger.
    l_miss = _new_ledger("miss")
    miss_calls = {"n": 0}

    def _fetch_missing(attempt: int):
        miss_calls["n"] += 1
        return [
            {
                "job_id": "j1",
                "job_type": "QUERY",
                "state": "DONE",
                "label_run_id": "g3fix02",
                "label_phase": "p1",
                "total_bytes_billed": 10_485_760,
            }
        ]

    with pytest.raises(
        RuntimeError, match="Incomplete JOBS_BY_USER telemetry after bounded polling"
    ):
        poll_provider_telemetry(
            _fetch_missing,
            expected_run_id="g3fix02",
            expected_job_ids={"j1", "j_never_arrives"},
            ledger=l_miss,
            expected_phase="p1",
            initial_delay_seconds=0.0,
            max_attempts=3,
            poll_interval_seconds=1.0,
            timeout_seconds=10.0,
            sleep_fn=lambda _: None,
            monotonic_fn=lambda: 0.0,
        )
    assert miss_calls["n"] == 3 and l_miss.snapshot()["ledger_halted"] is True

    # 3. Contradictory metadata (guard vs provider billed bytes mismatch) fails IMMEDIATELY on Attempt 1 (no retries!).
    l_contra = _new_ledger("contra")
    contra_calls = {"n": 0}

    def _fetch_contradictory(attempt: int):
        contra_calls["n"] += 1
        return [
            {
                "job_id": "j1",
                "job_type": "QUERY",
                "state": "DONE",
                "label_run_id": "g3fix02",
                "label_phase": "p1",
                "total_bytes_billed": 99_999_999,
            }
        ]

    with pytest.raises(RuntimeError, match="Contradictory JOBS_BY_USER telemetry"):
        poll_provider_telemetry(
            _fetch_contradictory,
            expected_run_id="g3fix02",
            expected_job_ids={"j1"},
            ledger=l_contra,
            expected_phase="p1",
            expected_bytes_by_job_id={"j1": 10_485_760},
            initial_delay_seconds=0.0,
            max_attempts=5,
            sleep_fn=lambda _: None,
            monotonic_fn=lambda: 0.0,
        )
    assert contra_calls["n"] == 1 and l_contra.snapshot()["ledger_halted"] is True

    # 4. Exhausted polling budget: Poll 1 consumes remaining budget; Poll 2 is blocked BEFORE submission!
    l_budget = _new_ledger("budget", allowance=150_000_000)
    budget_submits = {"n": 0}

    def _fetch_budgeted(attempt: int):
        res_id = f"tele_budget_{attempt}"
        l_budget.reserve(
            res_id,
            run_id="g3fix02",
            phase="telemetry_p1",
            principal="builder",
            job_kind="telemetry_query",
            reserved_bytes=100_000_000,
            halt_on_breach=True,
        )
        budget_submits["n"] += 1
        l_budget.settle_succeeded(
            res_id,
            actual_bytes_billed=100_000_000,
            job_ids=[f"tb-{attempt}"],
            expected_job_ids=[f"tb-{attempt}"],
        )
        return []  # incomplete -> triggers Attempt 2

    with pytest.raises(BudgetExceededError, match="Run budget exceeded"):
        poll_provider_telemetry(
            _fetch_budgeted,
            expected_run_id="g3fix02",
            expected_job_ids={"j1"},
            ledger=l_budget,
            expected_phase="p1",
            initial_delay_seconds=0.0,
            max_attempts=5,
            sleep_fn=lambda _: None,
            monotonic_fn=lambda: 0.0,
        )
    assert budget_submits["n"] == 1 and l_budget.snapshot()["ledger_halted"] is True


def test_eventual_consistency_sa_deletion_polling_delayed_timeout_and_permission_denied():
    """Targeted regression tests for bounded read-only IAM SA deletion propagation polling."""
    sa_emails = {
        "loader": "loader@p.iam.gserviceaccount.com",
        "builder": "builder@p.iam.gserviceaccount.com",
        "regional_reader": "north@p.iam.gserviceaccount.com",
        "exec_reader": "exec@p.iam.gserviceaccount.com",
    }

    # 1. Delayed deletion: builder returns 200 on Attempt 1, then 404 on Attempt 2.
    class _DelayedSession:
        def __init__(self):
            self.calls: dict[str, int] = {}

        def get(self, url, timeout=20):
            self.calls[url] = self.calls.get(url, 0) + 1
            if "builder@" in url and self.calls[url] == 1:
                return SimpleNamespace(status_code=200)
            return SimpleNamespace(status_code=404)

    clock = {"t": 0.0}

    def _sleep(sec: float):
        clock["t"] += sec

    checks, statuses, attempts = poll_service_account_absence(
        _DelayedSession(),
        project="p",
        sa_emails_by_role=sa_emails,
        timeout_seconds=30.0,
        poll_interval_seconds=5.0,
        sleep_fn=_sleep,
        monotonic_fn=lambda: clock["t"],
    )
    assert attempts == 2
    assert all(checks.values()) and all(v == 404 for v in statuses.values())

    # 2. Deadline expired while SA remains HTTP 200 -> fails closed in evaluate_teardown_audit!
    class _StuckSession:
        def get(self, url, timeout=20):
            return SimpleNamespace(status_code=200 if "builder@" in url else 404)

    clock2 = {"t": 0.0}

    def _sleep2(sec: float):
        clock2["t"] += max(sec, 10.0)

    checks2, statuses2, _ = poll_service_account_absence(
        _StuckSession(),
        project="p",
        sa_emails_by_role=sa_emails,
        timeout_seconds=20.0,
        poll_interval_seconds=10.0,
        sleep_fn=_sleep2,
        monotonic_fn=lambda: clock2["t"],
    )
    assert checks2["builder"] is False and statuses2["builder"] == 200
    with pytest.raises(AssertionError, match="did not confirm 404 on all 4 SAs"):
        evaluate_teardown_audit(
            dataset_checks={
                k: True for k in ("raw", "build", "opt", "full", "publish", "consumer")
            },
            bucket_absent=True,
            service_account_checks=checks2,
            custom_role_deleted=True,
            jobs_terminated_by_principal={k: 0 for k in CAMPAIGN_PRINCIPAL_ROLES},
            provider_observations={
                **_valid_provider_observations(0),
                "service_account_http_status": statuses2,
            },
        )

    # 3. Permission denied (HTTP 403) fails IMMEDIATELY without retrying!
    class _DeniedSession:
        def __init__(self):
            self.call_count = 0

        def get(self, url, timeout=20):
            self.call_count += 1
            return SimpleNamespace(status_code=403)

    dsess = _DeniedSession()
    with pytest.raises(PermissionError, match="Permission denied auditing service account"):
        poll_service_account_absence(
            dsess,
            project="p",
            sa_emails_by_role=sa_emails,
            timeout_seconds=30.0,
            poll_interval_seconds=5.0,
            sleep_fn=lambda _: None,
            monotonic_fn=lambda: 0.0,
        )
    assert dsess.call_count == 1


def test_provider_billing_compatibility_rls_ddl_rls_redacted_readers_and_denied_probes(tmp_path):
    """Targeted regression tests for BigQuery Row-Access Policy DDL, RLS reader billing redaction, and denied probes."""
    from revenue_platform.bigquery_controls import derive_budget_envelope

    # 1. Verified Row-Access Policy DDL succeeds; NEVER infers zero from billingTier=0 or missing fields on SELECT/other DDL.
    rls_ddl_job = SimpleNamespace(
        job_id="job-rls-ddl-1",
        statement_type="CREATE_ROW_ACCESS_POLICY",
        state="DONE",
        error_result=None,
        total_bytes_processed=None,
        total_bytes_billed=None,
        slot_millis=0,
        _properties={
            "statistics": {
                "query": {
                    "billingTier": 0,
                    "statementType": "CREATE_ROW_ACCESS_POLICY",
                    "ddlOperationPerformed": "CREATE",
                    "ddlTargetRowAccessPolicy": {
                        "tableId": "published_metric_values",
                        "policyId": "rls_exec_all",
                    },
                }
            }
        },
    )
    proof = extract_verified_rls_ddl_evidence(rls_ddl_job)
    assert proof is not None and proof["ddl_target_policy_id"] == "rls_exec_all"

    # SELECT with billingTier=0 and missing billing MUST return None (fail closed).
    fake_select = SimpleNamespace(
        job_id="job-select-0",
        statement_type="SELECT",
        state="DONE",
        error_result=None,
        total_bytes_processed=None,
        total_bytes_billed=None,
        slot_millis=0,
        _properties={"statistics": {"query": {"billingTier": 0, "statementType": "SELECT"}}},
    )
    assert extract_verified_rls_ddl_evidence(fake_select) is None

    # Wrong target table or non-null error_result MUST return None.
    wrong_table_ddl = SimpleNamespace(
        **{**rls_ddl_job.__dict__, "error_result": {"reason": "invalid"}}
    )
    assert extract_verified_rls_ddl_evidence(wrong_table_ddl) is None

    # 2. settle_authorized_reader_query: owner-observed billing vs RLS-redacted full reservation vs unverified fail-closed.
    env = derive_budget_envelope(GATE3_MAX_EXPENDITURE_CAD, ("fixture",))
    led = ExpenditureLedger(tmp_path / "reader-ledger.json", project_id="rmp-trial-2026")
    led.register_run(
        run_id="g3fix03",
        plan_sha256="a" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=int(env["derived_query_bytes_allowance"]),
    )

    class _FakeOwnerBQ:
        def __init__(self, jobs_map):
            self.jobs_map = jobs_map

        def get_job(self, jid, location=None):
            return self.jobs_map[jid]

    # Case A: Reader sees None, owner sees 10_485_760 -> settles as confirmed 10_485_760.
    led.reserve(
        "r_exec",
        run_id="g3fix03",
        phase="fixture_rbac",
        principal="exec_reader",
        job_kind="reader_query",
        reserved_bytes=100_000_000,
        halt_on_breach=True,
    )
    reader_j1 = SimpleNamespace(
        job_id="j-exec-1",
        total_bytes_billed=None,
        statement_type="SELECT",
        state="DONE",
        error_result=None,
    )
    owner_j1 = SimpleNamespace(
        job_id="j-exec-1",
        total_bytes_billed=10_485_760,
        statement_type="SELECT",
        state="DONE",
        error_result=None,
        labels={"run_id": "g3fix03", "phase": "fixture_rbac"},
    )
    out1 = settle_authorized_reader_query(
        ledger=led,
        reservation_id="r_exec",
        reader_job=reader_j1,
        owner_bq_client=_FakeOwnerBQ({"j-exec-1": owner_j1}),
        location="us-central1",
        expected_run_id="g3fix03",
        expected_phase="fixture_rbac",
        row_count=24,
    )
    assert out1["rls_redacted"] is False and out1["owner_attributed"] is True

    # Case B: Both reader & owner see None (documented BigQuery RLS redaction) -> retains FULL 100 MB reservation!
    led.reserve(
        "r_north",
        run_id="g3fix03",
        phase="fixture_rbac",
        principal="regional_reader",
        job_kind="reader_query",
        reserved_bytes=100_000_000,
        halt_on_breach=True,
    )
    reader_j2 = SimpleNamespace(
        job_id="j-north-1",
        total_bytes_billed=None,
        statement_type="SELECT",
        state="DONE",
        error_result=None,
    )
    owner_j2 = SimpleNamespace(
        job_id="j-north-1",
        total_bytes_billed=None,
        statement_type="SELECT",
        state="DONE",
        error_result=None,
        labels={"run_id": "g3fix03", "phase": "fixture_rbac"},
    )
    out2 = settle_authorized_reader_query(
        ledger=led,
        reservation_id="r_north",
        reader_job=reader_j2,
        owner_bq_client=_FakeOwnerBQ({"j-north-1": owner_j2}),
        location="us-central1",
        expected_run_id="g3fix03",
        expected_phase="fixture_rbac",
        row_count=6,
    )
    assert out2["rls_redacted"] is True and out2["retained_reservation_bytes"] == 100_000_000
    assert led.snapshot()["ledger_halted"] is False
    assert led.snapshot()["rls_redacted_reserved_bytes"] == 100_000_000
    assert led.snapshot()["confirmed_billed_query_bytes"] == 10_485_760

    # Case C: Unverified missing billing (wrong phase label) fails closed and halts ledger!
    led.reserve(
        "r_bad",
        run_id="g3fix03",
        phase="fixture_rbac",
        principal="regional_reader",
        job_kind="reader_query",
        reserved_bytes=100_000_000,
        halt_on_breach=True,
    )
    reader_j3 = SimpleNamespace(
        job_id="j-bad-1",
        total_bytes_billed=None,
        statement_type="SELECT",
        state="DONE",
        error_result=None,
    )
    owner_j3 = SimpleNamespace(
        job_id="j-bad-1",
        total_bytes_billed=None,
        statement_type="SELECT",
        state="DONE",
        error_result=None,
        labels={"run_id": "g3fix03", "phase": "wrong_phase"},
    )
    with pytest.raises(RuntimeError, match="Refused unverified missing billing"):
        settle_authorized_reader_query(
            ledger=led,
            reservation_id="r_bad",
            reader_job=reader_j3,
            owner_bq_client=_FakeOwnerBQ({"j-bad-1": owner_j3}),
            location="us-central1",
            expected_run_id="g3fix03",
            expected_phase="fixture_rbac",
            row_count=6,
        )
    assert led.snapshot()["ledger_halted"] is True

    # 3. Telemetry poller + reconciler accept verified RLS DDL, verified RLS-redacted reader, and verified denied probe;
    #    still reject unexplained missing billing on ordinary SELECT!
    mixed_rows = [
        {
            "job_id": "j-ddl",
            "job_type": "QUERY",
            "statement_type": "CREATE_ROW_ACCESS_POLICY",
            "state": "DONE",
            "error_reason": None,
            "label_run_id": "g3fix03",
            "label_phase": "fixture_checks",
            "total_bytes_processed": None,
            "total_bytes_billed": None,
            "total_slot_ms": 0,
            "principal_role": "builder",
        },
        {
            "job_id": "j-north-1",
            "job_type": "QUERY",
            "statement_type": "SELECT",
            "state": "DONE",
            "error_reason": None,
            "label_run_id": "g3fix03",
            "label_phase": "fixture_rbac",
            "total_bytes_processed": None,
            "total_bytes_billed": None,
            "total_slot_ms": 15,
            "principal_role": "regional_reader",
        },
        {
            "job_id": "j-neg-1",
            "job_type": "QUERY",
            "statement_type": "SELECT",
            "state": "DONE",
            "error_reason": "accessDenied",
            "label_run_id": "g3fix03",
            "label_phase": "fixture_neg_auth",
            "total_bytes_processed": None,
            "total_bytes_billed": None,
            "total_slot_ms": 0,
            "principal_role": "regional_reader",
        },
        {
            "job_id": "j-normal",
            "job_type": "QUERY",
            "statement_type": "SELECT",
            "state": "DONE",
            "error_reason": None,
            "label_run_id": "g3fix03",
            "label_phase": "fixture_checks",
            "total_bytes_processed": 1000,
            "total_bytes_billed": 10_485_760,
            "total_slot_ms": 20,
            "principal_role": "builder",
        },
    ]
    led_poll = ExpenditureLedger(tmp_path / "poll-ledger.json", project_id="rmp-trial-2026")
    led_poll.register_run(
        run_id="g3fix03",
        plan_sha256="a" * 64,
        gate="gate_3_fixture_smoke",
        approved_budget_cad=GATE3_MAX_EXPENDITURE_CAD,
        non_query_reserve_cad=Decimal("0.10"),
        derived_query_bytes_allowance=int(env["derived_query_bytes_allowance"]),
    )
    polled, attempts = poll_provider_telemetry(
        lambda _: mixed_rows,
        expected_run_id="g3fix03",
        expected_job_ids={"j-ddl", "j-north-1", "j-neg-1", "j-normal"},
        ledger=led_poll,
        rls_redacted_job_ids={"j-north-1"},
        denied_probe_job_ids={"j-neg-1"},
        initial_delay_seconds=0.0,
        max_attempts=2,
        sleep_fn=lambda _: None,
        monotonic_fn=lambda: 0.0,
    )
    assert attempts == 1 and len(polled) == 4
    rec_summary = reconcile_provider_telemetry(
        polled,
        {"j-ddl", "j-north-1", "j-neg-1", "j-normal"},
        expected_run_id="g3fix03",
        rls_redacted_job_ids={"j-north-1"},
        denied_probe_job_ids={"j-neg-1"},
    )
    assert rec_summary["metadata_ddl_job_count"] == 1
    assert rec_summary["rls_redacted_reader_job_count"] == 1
    assert rec_summary["denied_probe_job_count"] == 1
    assert rec_summary["query_job_count"] == 1
    assert rec_summary["confirmed_bytes_billed"] == 10_485_760

    # Without explicit RLS-redacted designation, missing billing on SELECT STILL fails closed!
    with pytest.raises(AssertionError, match="total_bytes_billed is invalid for j-north-1"):
        reconcile_provider_telemetry(
            polled,
            {"j-ddl", "j-north-1", "j-neg-1", "j-normal"},
            expected_run_id="g3fix03",
            rls_redacted_job_ids=set(),
            denied_probe_job_ids={"j-neg-1"},
        )

    # 4. Exporter accepts full-reservation RLS-redacted reader evidence and rejects unbacked/zero-charged RLS claim!
    exp_root = tmp_path / "exp_rls"
    exp_root.mkdir()
    plan_path, td_path, acc, tele, ledger_snap, intent, td_doc = _build_valid_export_fixture(
        exp_root
    )
    # Add an RLS-redacted regional_reader job with full 100 MB retained reservation.
    exp_led = ExpenditureLedger(
        tmp_path / "exp_rls" / "shared-ledger.json", project_id="rmp-secret-99"
    )
    exp_led.reserve(
        "read_north_1",
        run_id="ab12cd",
        phase="fixture_rbac",
        principal="regional_reader",
        job_kind="reader_query",
        reserved_bytes=100_000_000,
        halt_on_breach=True,
    )
    exp_led.settle_rls_redacted(
        "read_north_1",
        job_id="job-rls-north-exp",
        statement_type="SELECT",
        terminal_state="DONE",
        owner_audit_checked=True,
        owner_observed_bytes_billed=None,
    )
    new_ledger_snap = exp_led.snapshot()
    tele.append(
        {
            "job_id": "job-rls-north-exp",
            "job_type": "QUERY",
            "statement_type": "SELECT",
            "state": "DONE",
            "error_reason": None,
            "label_run_id": "ab12cd",
            "label_phase": "fixture_rbac",
            "principal_role": "regional_reader",
            "total_bytes_processed": None,
            "total_bytes_billed": None,
        }
    )
    acc["recorded_job_ids"] = sorted(set(acc["recorded_job_ids"]) | {"job-rls-north-exp"})
    acc["rls_redacted_reader_jobs"] = [
        {
            "job_id": "job-rls-north-exp",
            "reservation_id": "read_north_1",
            "principal": "regional_reader",
            "phase": "fixture_rbac",
            "owner_audit_checked": True,
            "retained_reservation_bytes": 100_000_000,
        }
    ]
    intent["recorded_job_ids"] = list(acc["recorded_job_ids"])
    td_body = {k: v for k, v in td_doc.items() if k != "teardown_audit_sha256"}
    td_body["run_intent_sha256"] = digest(intent)
    td_body["provider_observations"] = _valid_provider_observations(len(intent["recorded_job_ids"]))
    td_rebound = {"teardown_audit_sha256": digest(td_body), **td_body}
    td_path.write_text(canonical(td_rebound), encoding="utf-8")

    pdir = tmp_path / "exp_rls" / "priv"
    pdir.mkdir()
    (pdir / "acceptance.json").write_text(canonical(acc), encoding="utf-8")
    (pdir / "jobs-telemetry.json").write_text(canonical(tele), encoding="utf-8")
    (pdir / "expenditure-ledger.json").write_text(canonical(new_ledger_snap), encoding="utf-8")
    (pdir / "run-intent.json").write_text(canonical(intent), encoding="utf-8")
    assert (
        export_evidence(
            plan_path, pdir, td_path, tmp_path / "exp_rls" / "out_ok", project_id="rmp-secret-99"
        )["status"]
        == "exported"
    )

    # Tampering ledger to charge 0 bytes instead of full reservation MUST be rejected by exporter!
    tampered_led = json.loads(canonical(new_ledger_snap))
    for e in tampered_led["settled_entries"]:
        if e["reservation_id"] == "read_north_1":
            e["charged_bytes"] = 0
    tampered_led["committed_query_bytes"] = sum(
        int(e["charged_bytes"]) for e in tampered_led["settled_entries"]
    )
    (pdir / "expenditure-ledger.json").write_text(canonical(tampered_led), encoding="utf-8")
    with pytest.raises(ValueError, match="not backed by full retained reservation"):
        export_evidence(
            plan_path, pdir, td_path, tmp_path / "exp_rls" / "out_bad", project_id="rmp-secret-99"
        )


def _build_synthetic_duckdb_mart_schema(
    conn: duckdb.DuckDBPyConnection,
    *,
    region_rows: list[dict],
) -> list[dict]:
    """Populate minimal DuckDB analytics.* cent-grain & mart_metric_values tables mirroring untouched dbt/ SQL."""
    conn.execute("CREATE SCHEMA analytics")
    conn.execute("CREATE TABLE analytics.dim_account (region VARCHAR)")
    conn.execute(
        "CREATE TABLE analytics.mart_pipeline (date_day DATE, region VARCHAR, pipeline_cents BIGINT)"
    )
    conn.execute(
        "CREATE TABLE analytics.mart_flows ("
        "event_date DATE, region VARCHAR, bookings_cents BIGINT, invoiced_cents BIGINT, cash_cents BIGINT)"
    )
    conn.execute(
        "CREATE TABLE analytics.mart_arr (date_day DATE, region VARCHAR, arr_cents DECIMAL(18,2))"
    )
    conn.execute(
        "CREATE TABLE analytics.mart_cohorts ("
        "cohort_month DATE, region VARCHAR, wins BIGINT, mature_opportunities BIGINT, opportunities BIGINT)"
    )
    for row in region_rows:
        reg = row["region"]
        conn.execute("INSERT INTO analytics.dim_account VALUES (?)", [reg])
        conn.execute(
            "INSERT INTO analytics.mart_pipeline VALUES (DATE '2026-03-31', ?, ?)",
            [reg, row["pipeline_cents"]],
        )
        conn.execute(
            "INSERT INTO analytics.mart_flows VALUES (DATE '2026-02-15', ?, ?, ?, ?)",
            [reg, row["bookings_cents"], row["invoiced_cents"], row["cash_cents"]],
        )
        conn.execute(
            "INSERT INTO analytics.mart_arr VALUES (DATE '2026-03-31', ?, ?)",
            [reg, row["arr_cents"]],
        )
        conn.execute(
            "INSERT INTO analytics.mart_cohorts VALUES (DATE '2026-01-01', ?, ?, ?, ?)",
            [reg, row["wins"], row["mature"], row["mature"] + row["excluded"]],
        )

    # Execute the exact SQL expression from untouched dbt/models/marts/mart_metric_values.sql.
    cur = conn.execute(
        """
        WITH regions AS (SELECT DISTINCT region FROM analytics.dim_account UNION ALL SELECT 'ALL'),
        p AS (SELECT region, SUM(pipeline_cents) AS amount FROM analytics.mart_pipeline WHERE date_day = DATE '2026-03-31' GROUP BY region),
        f AS (SELECT region, SUM(bookings_cents) AS b, SUM(invoiced_cents) AS i, SUM(cash_cents) AS c FROM analytics.mart_flows WHERE event_date BETWEEN DATE '2026-01-01' AND DATE '2026-03-31' GROUP BY region),
        a AS (SELECT region, SUM(arr_cents) AS amount FROM analytics.mart_arr WHERE date_day = DATE '2026-03-31' GROUP BY region),
        w AS (SELECT region, SUM(wins) AS wins, SUM(mature_opportunities) AS mature, SUM(opportunities - mature_opportunities) AS excluded FROM analytics.mart_cohorts WHERE cohort_month BETWEEN DATE '2026-01-01' AND DATE '2026-03-31' GROUP BY region),
        by_region AS (
          SELECT r.region, COALESCE(p.amount, 0) AS pipeline, COALESCE(f.b, 0) AS bookings,
                 COALESCE(f.i, 0) AS invoiced, COALESCE(f.c, 0) AS cash, COALESCE(a.amount, 0) AS arr,
                 COALESCE(w.wins, 0) AS wins, COALESCE(w.mature, 0) AS mature, COALESCE(w.excluded, 0) AS excluded
          FROM regions r
          LEFT JOIN p ON r.region = p.region
          LEFT JOIN f ON r.region = f.region
          LEFT JOIN a ON r.region = a.region
          LEFT JOIN w ON r.region = w.region
          WHERE r.region <> 'ALL'
        ),
        combined AS (
          SELECT * FROM by_region
          UNION ALL
          SELECT 'ALL', SUM(pipeline), SUM(bookings), SUM(invoiced), SUM(cash), SUM(arr),
                 SUM(wins), SUM(mature), SUM(excluded)
          FROM by_region
        ),
        long_metrics AS (
          SELECT region, 'open_pipeline' AS metric_id, pipeline / 100.0 AS value, CAST(NULL AS DECIMAL(18,2)) AS numerator, CAST(NULL AS DECIMAL(18,2)) AS denominator, 0 AS excluded, 'USD' AS unit, '1.0' AS definition_version FROM combined
          UNION ALL SELECT region, 'net_bookings', bookings / 100.0, NULL, NULL, 0, 'USD', '1.0' FROM combined
          UNION ALL SELECT region, 'net_invoiced', invoiced / 100.0, NULL, NULL, 0, 'USD', '1.0' FROM combined
          UNION ALL SELECT region, 'cash_received', cash / 100.0, NULL, NULL, 0, 'USD', '1.0' FROM combined
          UNION ALL SELECT region, 'period_end_arr', arr / 100.0, NULL, NULL, 0, 'USD', '1.0' FROM combined
          UNION ALL SELECT region, 'cohort_win_rate', wins * 1.0 / NULLIF(mature, 0), wins, mature, excluded, 'ratio', '1.0' FROM combined
        )
        SELECT region, metric_id, CAST(value AS DECIMAL(18,8)) AS value, numerator, denominator, excluded, unit, definition_version,
               DATE '2026-01-01' AS period_start, DATE '2026-03-31' AS period_end
        FROM long_metrics
        ORDER BY metric_id, region
        """
    )
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def test_g4ent01_reproduced_enterprise_arr_exact_cent_oracle_and_zero_tolerance():
    """Reproduce the exact 3 g4ent01 Enterprise ARR DOUBLE discrepancies and verify strict zero-tolerance parity."""
    conn = duckdb.connect(":memory:")
    try:
        published = _build_synthetic_duckdb_mart_schema(
            conn,
            region_rows=[
                {
                    "region": "APAC",
                    "pipeline_cents": 4415166069,
                    "bookings_cents": 3971093171,
                    "invoiced_cents": 3942136762,
                    "cash_cents": 3589688287,
                    "arr_cents": Decimal("15073408080.00"),
                    "wins": 3075,
                    "mature": 16776,
                    "excluded": 7297,
                },
                {
                    "region": "EMEA",
                    "pipeline_cents": 4457213694,
                    "bookings_cents": 3935924898,
                    "invoiced_cents": 3809435482,
                    "cash_cents": 3599875556,
                    "arr_cents": Decimal("15115266600.00"),
                    "wins": 3147,
                    "mature": 16860,
                    "excluded": 7214,
                },
                {
                    "region": "East",
                    "pipeline_cents": 4469983548,
                    "bookings_cents": 3957405841,
                    "invoiced_cents": 3725156710,
                    "cash_cents": 3404284224,
                    "arr_cents": Decimal("15067713780.00"),
                    "wins": 3162,
                    "mature": 16746,
                    "excluded": 7255,
                },
                {
                    "region": "North",
                    "pipeline_cents": 4461417776,
                    "bookings_cents": 3847362656,
                    "invoiced_cents": 3609741278,
                    "cash_cents": 3442032599,
                    "arr_cents": Decimal("15090799380.00"),
                    "wins": 3169,
                    "mature": 16761,
                    "excluded": 7338,
                },
                {
                    "region": "West",
                    "pipeline_cents": 4429894215,
                    "bookings_cents": 4034072293,
                    "invoiced_cents": 3855809223,
                    "cash_cents": 3425314772,
                    "arr_cents": Decimal("15091807500.00"),
                    "wins": 3147,
                    "mature": 16950,
                    "excluded": 7123,
                },
            ],
        )

        # Confirm untouched DuckDB SQL indeed produces the exact +0.00000002 DOUBLE artifact on APAC, East, North.
        pub_arr = {
            r["region"]: Decimal(str(r["value"]))
            for r in published
            if r["metric_id"] == "period_end_arr"
        }
        assert pub_arr["APAC"] == Decimal("150734080.80000002")
        assert pub_arr["East"] == Decimal("150677137.80000002")
        assert pub_arr["North"] == Decimal("150907993.80000002")
        assert pub_arr["ALL"] == Decimal("754389953.40000000")

        exact_metrics, discrepancies = derive_exact_cent_duckdb_oracle_metrics(conn, published)
        assert len(exact_metrics) == 36
        assert [(d["metric_id"], d["region"]) for d in discrepancies] == [
            ("period_end_arr", "APAC"),
            ("period_end_arr", "East"),
            ("period_end_arr", "North"),
        ]
        for d in discrepancies:
            assert d["duckdb_division_type"] == "DOUBLE"
            assert d["matches_deterministic_double_conversion"] is True
            assert Decimal(d["delta_published_minus_exact"]) == Decimal("0.00000002")

        exact_arr = {
            r["region"]: Decimal(str(r["value"]))
            for r in exact_metrics
            if r["metric_id"] == "period_end_arr"
        }
        assert exact_arr["APAC"] == Decimal("150734080.80")
        assert exact_arr["East"] == Decimal("150677137.80")
        assert exact_arr["North"] == Decimal("150907993.80")
        assert (
            sum(v for k, v in exact_arr.items() if k != "ALL")
            == exact_arr["ALL"]
            == Decimal("754389953.40")
        )

        # BigQuery exact values (e.g. '150734080.8') MUST pass with zero-tolerance equality.
        bq_exact_rows = [dict(r) for r in exact_metrics]
        parity = cross_engine_metric_parity(
            bq_exact_rows,
            exact_metrics,
            oracle_engine="duckdb_untouched_dbt",
            monetary_reference_source=EXACT_MONETARY_REFERENCE_SOURCE,
            duckdb_double_conversion_discrepancies=discrepancies,
        )
        assert parity["exact_decimal_parity"] is True
        assert parity["zero_tolerance_enforced"] is True
        assert len(parity["duckdb_published_double_conversion_discrepancies"]) == 3

        # If BigQuery itself ever emitted DuckDB's +0.00000002 artifact, strict zero-tolerance MUST reject it!
        bq_with_float_drift = [dict(r) for r in exact_metrics]
        for r in bq_with_float_drift:
            if r["metric_id"] == "period_end_arr" and r["region"] == "APAC":
                r["value"] = "150734080.80000002"
        with pytest.raises(AssertionError, match="Cross-engine financial metric drift detected"):
            cross_engine_metric_parity(bq_with_float_drift, exact_metrics)
    finally:
        conn.close()


def test_exact_cent_oracle_stress_scale_monetary_magnitudes():
    """Verify exact Decimal monetary calculation and deterministic DOUBLE proof at ~3x Stress magnitudes (~$2.26B)."""
    conn = duckdb.connect(":memory:")
    try:
        published = _build_synthetic_duckdb_mart_schema(
            conn,
            region_rows=[
                {
                    "region": "APAC",
                    "pipeline_cents": 13245498207,
                    "bookings_cents": 11913279513,
                    "invoiced_cents": 11826410286,
                    "cash_cents": 10769064861,
                    "arr_cents": Decimal("45220224240.00"),
                    "wins": 9225,
                    "mature": 50328,
                    "excluded": 21891,
                },
                {
                    "region": "EMEA",
                    "pipeline_cents": 13371641082,
                    "bookings_cents": 11807774694,
                    "invoiced_cents": 11428306446,
                    "cash_cents": 10799626668,
                    "arr_cents": Decimal("45345799800.00"),
                    "wins": 9441,
                    "mature": 50580,
                    "excluded": 21642,
                },
                {
                    "region": "East",
                    "pipeline_cents": 13409950644,
                    "bookings_cents": 11872217523,
                    "invoiced_cents": 11175470130,
                    "cash_cents": 10212852672,
                    "arr_cents": Decimal("45203141340.00"),
                    "wins": 9486,
                    "mature": 50238,
                    "excluded": 21765,
                },
                {
                    "region": "North",
                    "pipeline_cents": 13384253328,
                    "bookings_cents": 11542087968,
                    "invoiced_cents": 10829223834,
                    "cash_cents": 10326097797,
                    "arr_cents": Decimal("45272398140.00"),
                    "wins": 9507,
                    "mature": 50283,
                    "excluded": 22014,
                },
                {
                    "region": "West",
                    "pipeline_cents": 13289682645,
                    "bookings_cents": 12102216879,
                    "invoiced_cents": 11567427669,
                    "cash_cents": 10275944316,
                    "arr_cents": Decimal("45275422500.00"),
                    "wins": 9441,
                    "mature": 50850,
                    "excluded": 21369,
                },
            ],
        )
        # At Stress-scale ALL ($2,263,169,860.20), DuckDB DOUBLE cast drifts by -0.00000032 (2263169860.19999968).
        pub_all_arr = next(
            Decimal(str(r["value"]))
            for r in published
            if r["metric_id"] == "period_end_arr" and r["region"] == "ALL"
        )
        assert pub_all_arr == Decimal("2263169860.19999968")

        exact_metrics, discrepancies = derive_exact_cent_duckdb_oracle_metrics(conn, published)
        exact_all_arr = next(
            Decimal(str(r["value"]))
            for r in exact_metrics
            if r["metric_id"] == "period_end_arr" and r["region"] == "ALL"
        )
        assert exact_all_arr == Decimal("2263169860.20")
        all_disc = next(
            d for d in discrepancies if d["metric_id"] == "period_end_arr" and d["region"] == "ALL"
        )
        assert all_disc["duckdb_published_value"] == "2263169860.19999968"
        assert Decimal(all_disc["exact_monetary_value"]) == Decimal("2263169860.20")
        assert all_disc["matches_deterministic_double_conversion"] is True

        # Exact Stress-scale BigQuery values pass strictly; even 0.00000001 off fails.
        bq_rows = [dict(r) for r in exact_metrics]
        assert cross_engine_metric_parity(bq_rows, exact_metrics)["exact_decimal_parity"] is True
        bq_off = [dict(r) for r in exact_metrics]
        for r in bq_off:
            if r["metric_id"] == "period_end_arr" and r["region"] == "ALL":
                r["value"] = "2263169860.19999999"
        with pytest.raises(AssertionError, match="Cross-engine financial metric drift detected"):
            cross_engine_metric_parity(bq_off, exact_metrics)
    finally:
        conn.close()


def test_exact_cent_oracle_rejects_genuine_cent_and_subcent_discrepancies():
    """Prove zero generic floating-point tolerance: genuine cent and sub-cent errors fail closed everywhere."""
    # 1. Genuine cent (+0.01) and sub-cent (+0.0001, +0.00000001, -0.00000002) errors in DuckDB published value
    #    MUST be rejected because they do not equal DuckDB's deterministic DOUBLE cast.
    for bad_published in (
        Decimal("150734080.81000000"),  # +1 cent
        Decimal("150734080.79000000"),  # -1 cent
        Decimal("150734080.80010000"),  # +0.01 cent (sub-cent)
        Decimal("150734080.80000001"),  # +1e-8 (wrong sign/ULP vs deterministic .80000002)
        Decimal("150734080.79999998"),  # -2e-8 (opposite direction vs deterministic .80000002)
    ):
        with pytest.raises(AssertionError, match="does not match exact value"):
            reconcile_monetary_cent_reference(
                Decimal("15073408080.00"),
                bad_published,
                duckdb_division_type="DOUBLE",
            )

    # 2. Even the exact .80000002 artifact MUST be rejected if DuckDB division type was NOT DOUBLE!
    with pytest.raises(AssertionError, match="without DOUBLE promotion"):
        reconcile_monetary_cent_reference(
            Decimal("15073408080.00"),
            Decimal("150734080.80000002"),
            duckdb_division_type="DECIMAL(38,3)",
        )

    # 3. Lossy Python float inputs MUST be rejected immediately.
    with pytest.raises(TypeError, match="lossy float"):
        reconcile_monetary_cent_reference(
            15073408080.0, Decimal("150734080.80"), duckdb_division_type="DOUBLE"
        )
    with pytest.raises(TypeError, match="lossy float"):
        reconcile_monetary_cent_reference(
            Decimal("15073408080.00"), 150734080.8, duckdb_division_type="DOUBLE"
        )

    # 4. BigQuery vs exact oracle MUST reject cent and sub-cent differences down to 1e-8.
    oracle_row = [
        {
            "region": "APAC",
            "metric_id": "period_end_arr",
            "value": "150734080.80",
            "numerator": None,
            "denominator": None,
            "excluded": 0,
            "unit": "USD",
            "definition_version": "1.0",
            "period_start": "2026-01-01",
            "period_end": "2026-03-31",
        }
    ]
    for bad_bq in ("150734080.81", "150734080.8001", "150734080.80000001", "150734080.79999999"):
        bq_row = [{**oracle_row[0], "value": bad_bq}]
        with pytest.raises(AssertionError, match="Cross-engine financial metric drift detected"):
            cross_engine_metric_parity(bq_row, oracle_row)


def test_exact_cent_oracle_negative_null_and_strict_eight_decimal_ratios():
    """Verify negative monetary amounts, NULL handling, and strict 8-decimal cohort_win_rate enforcement."""
    # 1. Negative Enterprise-magnitude monetary value (-15073408080.00 cents -> -150734080.80 vs DuckDB -150734080.80000002).
    neg_exact, neg_disc = reconcile_monetary_cent_reference(
        Decimal("-15073408080.00"),
        Decimal("-150734080.80000002"),
        duckdb_division_type="DOUBLE",
    )
    assert neg_exact == Decimal("-150734080.80")
    assert neg_disc is not None and neg_disc["matches_deterministic_double_conversion"] is True

    # Negative cent error (-150734080.81) still fails closed.
    with pytest.raises(AssertionError, match="does not match exact value"):
        reconcile_monetary_cent_reference(
            Decimal("-15073408080.00"),
            Decimal("-150734080.81"),
            duckdb_division_type="DOUBLE",
        )

    # 2. NULL monetary cent handling (NULL==NULL passes; NULL vs non-NULL fails closed both ways).
    null_exact, null_disc = reconcile_monetary_cent_reference(
        None, None, duckdb_division_type="DOUBLE"
    )
    assert null_exact is None and null_disc is None
    with pytest.raises(AssertionError, match="NULL cent-grain reference"):
        reconcile_monetary_cent_reference(None, Decimal("0.00"), duckdb_division_type="DOUBLE")
    with pytest.raises(AssertionError, match="disagrees with NULL published value"):
        reconcile_monetary_cent_reference(Decimal("0.00"), None, duckdb_division_type="DOUBLE")

    # 3. End-to-end DuckDB schema with negative flows, NULL cohort_win_rate (mature=0), and strict 1/31 ratio.
    conn = duckdb.connect(":memory:")
    try:
        published = _build_synthetic_duckdb_mart_schema(
            conn,
            region_rows=[
                {
                    "region": "North",
                    "pipeline_cents": 0,
                    "bookings_cents": -15073408080,
                    "invoiced_cents": -50000,
                    "cash_cents": 0,
                    "arr_cents": Decimal("-15073408080.00"),
                    "wins": 1,
                    "mature": 31,
                    "excluded": 5,
                },
                {
                    "region": "South",
                    "pipeline_cents": 0,
                    "bookings_cents": 0,
                    "invoiced_cents": 0,
                    "cash_cents": 0,
                    "arr_cents": Decimal("0.00"),
                    "wins": 0,
                    "mature": 0,
                    "excluded": 3,
                },
            ],
        )
        exact_metrics, discrepancies = derive_exact_cent_duckdb_oracle_metrics(conn, published)
        by_key = {(r["metric_id"], r["region"]): r for r in exact_metrics}

        # Negative ARR and negative net_bookings exact values verified; DuckDB DOUBLE drift (-150734080.80000002)
        # documented deterministically for both metrics on North and ALL (4 rows).
        assert Decimal(by_key[("period_end_arr", "North")]["value"]) == Decimal("-150734080.80")
        assert Decimal(by_key[("net_bookings", "North")]["value"]) == Decimal("-150734080.80")
        assert [(d["metric_id"], d["region"]) for d in discrepancies] == [
            ("net_bookings", "ALL"),
            ("net_bookings", "North"),
            ("period_end_arr", "ALL"),
            ("period_end_arr", "North"),
        ]

        # NULL cohort_win_rate preserved for South (mature=0); exact 8-decimal 1/31 = 0.03225806 for North & ALL.
        assert by_key[("cohort_win_rate", "South")]["value"] is None
        assert Decimal(by_key[("cohort_win_rate", "North")]["value"]) == Decimal("0.03225806")
        assert Decimal(by_key[("cohort_win_rate", "ALL")]["value"]) == Decimal("0.03225806")

        # Strict 8-decimal ratio rejection: 0.03225807 (off by 1e-8 / double rounding) MUST fail in BOTH oracle & parity.
        tampered_ratio_pub = [dict(r) for r in published]
        for r in tampered_ratio_pub:
            if r["metric_id"] == "cohort_win_rate" and r["region"] == "North":
                r["value"] = Decimal("0.03225807")
        with pytest.raises(AssertionError, match="Strict 8-decimal cohort_win_rate mismatch"):
            derive_exact_cent_duckdb_oracle_metrics(conn, tampered_ratio_pub)

        bq_bad_ratio = [dict(r) for r in exact_metrics]
        for r in bq_bad_ratio:
            if r["metric_id"] == "cohort_win_rate" and r["region"] == "North":
                r["value"] = "0.03225807"
        with pytest.raises(AssertionError, match="Cross-engine financial metric drift detected"):
            cross_engine_metric_parity(bq_bad_ratio, exact_metrics)

        # NULL vs 0 ratio mismatch MUST fail closed.
        bq_null_to_zero = [dict(r) for r in exact_metrics]
        for r in bq_null_to_zero:
            if r["metric_id"] == "cohort_win_rate" and r["region"] == "South":
                r["value"] = "0.00000000"
        with pytest.raises(AssertionError, match="Cross-engine financial metric drift detected"):
            cross_engine_metric_parity(bq_null_to_zero, exact_metrics)
    finally:
        conn.close()
