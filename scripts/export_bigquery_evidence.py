"""Sanitized public evidence exporter with strict cross-phase job binding & teardown proof (Workstreams 2 & 3).

Independently reconciles:
1. Plan identity, run identity, project_hash, source_sha256, and required run-intent.json.
2. Every dbt build bound to its exact phase, settled reservation_ids, 45 node_job_bindings,
   provider job inventory, and execution outcome — rejecting missing job IDs and rejecting reuse
   of the same provider job across unrelated phases or pruning probes.
3. Explicit distinction between legitimate non-query operations (LOAD, GCS upload, denied probes)
   and missing query execution evidence.
4. Settled expenditure vs provider telemetry and independently recomputed run, Gate 3, and
   cumulative CA$15 budget compliance.
5. Sealed teardown-audit.json bound to plan_sha256, run_id, project_hash, run_intent_sha256,
   and actual provider observations (including independent BigQuery API job-termination proof).
"""

from __future__ import annotations

import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path

from revenue_platform.bigquery_acceptance import (
    LEGITIMATE_NON_QUERY_KINDS,
    REQUIRED_NEGATIVE_PROBES,
    REQUIRED_POSITIVE_PROBES,
    REQUIRED_PRUNING_PROBES,
    evaluate_teardown_audit,
    reconcile_provider_telemetry,
)
from revenue_platform.bigquery_controls import (
    GATE3_MAX_EXPENDITURE_CAD,
    MAX_EXPENDITURE_CAD,
    bytes_to_cad,
    redact_record,
)
from revenue_platform.runtime import MODELS, canonical, digest

REQUIRED_DBT_BUILDS = (
    "arm_a_initial",
    "arm_b_initial",
    "arm_a_incremental",
    "arm_b_incremental",
    "arm_b_replay",
    "independent_full",
)


def export_evidence(
    plan_path: Path,
    private_run_dir: Path,
    teardown_audit_path: Path,
    output_dir: Path,
    *,
    project_id: str,
    redacted_emails: tuple[str, ...] = (),
) -> dict:
    if output_dir.exists():
        raise FileExistsError(f"Refusing to overwrite existing evidence directory: {output_dir}")

    plan_env = json.loads(plan_path.read_text(encoding="utf-8"))
    plan = plan_env["plan"]
    expected_plan_sha = plan_env["plan_sha256"]
    if digest(plan) != expected_plan_sha:
        raise ValueError("Plan file failed embedded plan_sha256 integrity check")
    expected_run_id = plan["resources"]["run_id"]
    expected_project_hash = hashlib.sha256(
        plan["resources"]["project"].encode("utf-8")
    ).hexdigest()[:16]

    acceptance = json.loads((private_run_dir / "acceptance.json").read_text(encoding="utf-8"))
    telemetry = json.loads((private_run_dir / "jobs-telemetry.json").read_text(encoding="utf-8"))
    ledger = json.loads((private_run_dir / "expenditure-ledger.json").read_text(encoding="utf-8"))
    teardown = json.loads(teardown_audit_path.read_text(encoding="utf-8"))

    run_intent_path = private_run_dir / "run-intent.json"
    if not run_intent_path.exists():
        raise ValueError("Missing required run-intent.json for campaign and teardown binding")
    run_intent = json.loads(run_intent_path.read_text(encoding="utf-8"))
    expected_intent_sha = digest(run_intent)

    # 1. Cross-file plan identity, run identity, project_hash, and source binding.
    if acceptance.get("plan_sha256") != expected_plan_sha:
        raise ValueError("Acceptance plan_sha256 does not match approved plan")
    if acceptance.get("run_id") != expected_run_id:
        raise ValueError("Acceptance run_id does not match approved plan")
    if acceptance.get("source_sha256") != plan.get("source_sha256"):
        raise ValueError("Acceptance source_sha256 does not match approved plan source snapshot")
    if (
        run_intent.get("plan_sha256") != expected_plan_sha
        or run_intent.get("run_id") != expected_run_id
    ):
        raise ValueError("run-intent.json contradicts approved plan or run_id")
    if run_intent.get("project_hash") != expected_project_hash:
        raise ValueError("run-intent.json project_hash contradicts approved plan project")
    if run_intent.get("status") != "completed":
        raise ValueError(f"run-intent.json status is {run_intent.get('status')!r}, not 'completed'")
    if expected_run_id not in (ledger.get("runs") or {}):
        raise ValueError("Expenditure ledger does not contain approved run_id")
    run_ledger_meta = ledger["runs"][expected_run_id]
    if run_ledger_meta.get("plan_sha256") != expected_plan_sha:
        raise ValueError("Expenditure ledger run plan_sha256 contradicts approved plan")
    if acceptance.get("status") != "passed":
        raise ValueError("Cannot export failed acceptance record as passed evidence")

    # 2. Independently verify expenditure ledger arithmetic & active reservations.
    if ledger.get("within_budget") is not True or ledger.get("ledger_halted") is not False:
        raise ValueError(
            "Expenditure ledger failed budget check or halted on breach/ambiguous submission"
        )
    if ledger.get("active_reservations"):
        raise ValueError("Expenditure ledger still has unsettled active_reservations")
    recomputed_settled_bytes = sum(
        int(e["charged_bytes"]) for e in ledger.get("settled_entries", [])
    )
    if recomputed_settled_bytes != int(ledger.get("committed_query_bytes", -1)):
        raise ValueError(
            f"Contradictory ledger committed_query_bytes={ledger.get('committed_query_bytes')} "
            f"!= sum(settled_entries)={recomputed_settled_bytes}"
        )
    for hr in ledger.get("halt_resolutions") or []:
        if (
            not hr.get("reconciled_run_id")
            or len(str(hr.get("teardown_audit_sha256") or "")) != 64
            or len(str(hr.get("run_intent_sha256") or "")) != 64
        ):
            raise ValueError(f"Invalid or unaudited halt_resolution record in ledger: {hr}")

    # Index telemetry & run-scoped settled ledger reservations for strict cross-phase verification.
    if not telemetry:
        raise AssertionError(
            "Provider telemetry is empty; cannot validate cloud execution or spend"
        )
    telemetry_by_id: dict[str, dict] = {}
    for row in telemetry:
        jid = str(row.get("job_id") or "").strip()
        if not jid:
            raise ValueError("Telemetry row missing job_id")
        if jid in telemetry_by_id:
            raise ValueError(f"Duplicate job_id in jobs-telemetry.json: {jid}")
        telemetry_by_id[jid] = row

    run_settled_by_res: dict[str, dict] = {}
    ledger_job_phase_claims: dict[str, str] = {}
    for entry in ledger.get("settled_entries", []):
        if entry.get("run_id") != expected_run_id:
            continue
        rid = str(entry.get("reservation_id") or "")
        if not rid or rid in run_settled_by_res:
            raise ValueError(f"Invalid or duplicate settled reservation_id: {rid!r}")
        run_settled_by_res[rid] = entry
        ep = str(entry.get("phase") or "")
        for jid in entry.get("job_ids") or ():
            jstr = str(jid)
            prev_phase = ledger_job_phase_claims.get(jstr)
            if prev_phase is not None and prev_phase != ep:
                raise ValueError(
                    f"Provider job_id {jstr} reused across unrelated ledger phases: {prev_phase!r} vs {ep!r}"
                )
            ledger_job_phase_claims[jstr] = ep

    # 3. Complete profile, phase-bound dbt build (15 models / 30 tests), disjoint job IDs, parity, oracle & RBAC/RLS.
    planned_profiles = list(plan["profiles"])
    if list(acceptance.get("profiles_executed", [])) != planned_profiles:
        raise ValueError("Executed profiles do not match approved plan profiles")

    referenced_job_ids: set[str] = set(str(j) for j in acceptance.get("recorded_job_ids") or [])
    referenced_job_ids.update(str(j) for j in run_intent.get("recorded_job_ids") or [])
    for entry in run_settled_by_res.values():
        referenced_job_ids.update(str(j) for j in entry.get("job_ids") or [])

    claimed_jobs_by_scope: dict[str, str] = {}

    def _claim_unique_query_job(jid: str, *, scope: str, expected_phase: str) -> None:
        if not jid:
            raise ValueError(f"Missing job_id in {scope}")
        prev = claimed_jobs_by_scope.get(jid)
        if prev is not None:
            raise ValueError(
                f"Provider job_id {jid} reused across unrelated scopes: {prev} vs {scope}"
            )
        trow = telemetry_by_id.get(jid)
        if trow is None:
            raise ValueError(f"Job ID {jid} referenced by {scope} missing from jobs-telemetry.json")
        if trow.get("label_run_id") != expected_run_id:
            raise ValueError(
                f"Job ID {jid} in {scope} has label_run_id={trow.get('label_run_id')!r} != {expected_run_id!r}"
            )
        if trow.get("label_phase") != expected_phase:
            raise ValueError(
                f"Job ID {jid} in {scope} has label_phase={trow.get('label_phase')!r} != {expected_phase!r}"
            )
        if str(trow.get("job_type") or "").upper() != "QUERY":
            raise ValueError(
                f"Job ID {jid} in {scope} is job_type={trow.get('job_type')!r}, expected QUERY"
            )
        claimed_jobs_by_scope[jid] = scope

    for profile in planned_profiles:
        p_report = acceptance["profiles"][profile]
        dbt_builds = p_report.get("dbt_builds") or {}
        for bname in REQUIRED_DBT_BUILDS:
            expected_phase = f"{profile}_{bname}"
            scope = f"{profile}/{bname}"
            b = dbt_builds.get(bname)
            if (
                not b
                or b.get("execution_outcome") != "passed"
                or b.get("models_passed") != 15
                or b.get("tests_passed") != 30
            ):
                raise ValueError(f"Incomplete or non-passing dbt build evidence in {scope}")
            if b.get("phase") != expected_phase:
                raise ValueError(
                    f"dbt build phase mismatch in {scope}: {b.get('phase')!r} != {expected_phase!r}"
                )

            res_ids = list(b.get("reservation_ids") or [])
            if not res_ids:
                raise ValueError(f"dbt build {scope} missing bound ledger reservation_ids")
            reserved_job_ids: set[str] = set()
            for rid in res_ids:
                entry = run_settled_by_res.get(rid)
                if entry is None:
                    raise ValueError(
                        f"dbt build {scope} references unknown settled reservation_id {rid!r}"
                    )
                if entry.get("outcome") != "succeeded" or entry.get("phase") != expected_phase:
                    raise ValueError(
                        f"dbt build {scope} reservation {rid!r} has outcome={entry.get('outcome')!r}, "
                        f"phase={entry.get('phase')!r} != {expected_phase!r}"
                    )
                reserved_job_ids.update(str(j) for j in entry.get("job_ids") or [])

            dbt_job_ids = [str(j).strip() for j in (b.get("dbt_job_ids") or []) if str(j).strip()]
            provider_job_ids = [
                str(j).strip() for j in (b.get("provider_job_ids") or []) if str(j).strip()
            ]
            if not dbt_job_ids or not provider_job_ids:
                raise ValueError(f"dbt build {scope} missing dbt_job_ids or provider_job_ids")
            if not set(dbt_job_ids).issubset(set(provider_job_ids)):
                raise ValueError(f"dbt build {scope} dbt_job_ids not covered by provider_job_ids")
            if not set(provider_job_ids).issubset(reserved_job_ids):
                raise ValueError(
                    f"dbt build {scope} provider_job_ids not bound to settled phase reservations"
                )

            bindings = b.get("node_job_bindings") or []
            model_bindings = [nb for nb in bindings if nb.get("resource_type") == "model"]
            test_bindings = [nb for nb in bindings if nb.get("resource_type") == "test"]
            if len(model_bindings) != 15 or len(test_bindings) != 30:
                raise ValueError(
                    f"dbt build {scope} must bind all 15 models and 30 tests to job IDs "
                    f"(found {len(model_bindings)} models, {len(test_bindings)} tests)"
                )
            for nb in bindings:
                njid = str(nb.get("job_id") or "").strip()
                if (
                    not njid
                    or njid not in set(dbt_job_ids)
                    or nb.get("status") not in ("success", "pass")
                ):
                    raise ValueError(f"Invalid or missing node_job_binding in {scope}: {nb}")

            for jid in sorted(set(provider_job_ids)):
                _claim_unique_query_job(jid, scope=scope, expected_phase=expected_phase)
            referenced_job_ids.update(provider_job_ids)

        for arm in ("arm_a_parity", "arm_b_parity"):
            models = {m["model"] for m in p_report[arm]}
            if models != set(MODELS):
                raise ValueError(f"Incomplete model parity in {profile}/{arm}")
            if not all(
                m["exact_multiset_equal"] and m["column_contract_equal"] for m in p_report[arm]
            ):
                raise ValueError(f"Failed parity record in {profile}/{arm}")

        pruning = p_report.get("pruning_comparison") or {}
        for arm_name in ("unoptimized", "optimized"):
            arm_probes = pruning.get(arm_name) or {}
            for probe_name in REQUIRED_PRUNING_PROBES:
                probe = arm_probes.get(probe_name)
                if not probe or not str(probe.get("job_id") or "").strip():
                    raise ValueError(
                        f"Missing pruning probe job_id in {profile}/{arm_name}/{probe_name}"
                    )
                pjid = str(probe["job_id"]).strip()
                _claim_unique_query_job(
                    pjid,
                    scope=f"{profile}/pruning/{arm_name}/{probe_name}",
                    expected_phase=f"{profile}_pruning",
                )
                referenced_job_ids.add(pjid)

        for nq in p_report.get("non_query_operations") or []:
            kind = nq.get("operation_kind")
            if kind not in LEGITIMATE_NON_QUERY_KINDS:
                raise ValueError(f"Unrecognized non_query_operation kind in {profile}: {kind!r}")
            if kind == "bq_load_job":
                ljid = str(nq.get("job_id") or "").strip()
                if not ljid or ljid not in telemetry_by_id:
                    raise ValueError(
                        f"Non-query bq_load_job missing from telemetry in {profile}: {ljid!r}"
                    )
                if str(telemetry_by_id[ljid].get("job_type") or "").upper() != "LOAD":
                    raise ValueError(f"Non-query bq_load_job {ljid} does not have job_type == LOAD")
                referenced_job_ids.add(ljid)
            elif kind in ("bq_rls_policy_ddl", "bq_denied_probe_job"):
                djid = str(nq.get("job_id") or "").strip()
                if not djid or djid not in telemetry_by_id:
                    raise ValueError(
                        f"Non-query {kind} missing from telemetry in {profile}: {djid!r}"
                    )
                referenced_job_ids.add(djid)

        oracle = p_report.get("cross_engine_oracle") or {}
        if (
            oracle.get("oracle_engine") != "duckdb_untouched_dbt"
            or oracle.get("exact_decimal_parity") is not True
        ):
            raise ValueError(f"Missing independent DuckDB oracle parity in {profile}")
        rbac = p_report.get("rbac_and_rls") or {}
        if (
            rbac.get("rbac_and_rls_passed") is not True
            or rbac.get("authorized_view_boundary_verified") is not True
        ):
            raise ValueError(f"RBAC/RLS or Authorized View boundary not verified in {profile}")
        pos_names = {
            p["probe"] for p in rbac.get("positive_probes", []) if p.get("allowed") is True
        }
        neg_names = {p["probe"] for p in rbac.get("negative_probes", []) if p.get("denied") is True}
        if not set(REQUIRED_POSITIVE_PROBES).issubset(pos_names):
            raise ValueError(f"Missing positive authorization probes in {profile}")
        if not set(REQUIRED_NEGATIVE_PROBES).issubset(neg_names):
            raise ValueError(f"Missing negative authorization probes in {profile}")

    # 4. Verify RLS-redacted reader jobs, reconcile complete job inventory, and check cost consistency.
    rls_redacted_records = list(acceptance.get("rls_redacted_reader_jobs") or [])
    rls_redacted_ids: set[str] = set()
    for rrec in rls_redacted_records:
        rjid = str(rrec.get("job_id") or "").strip()
        rrid = str(rrec.get("reservation_id") or "").strip()
        if not rjid or not rrid or rrec.get("owner_audit_checked") is not True:
            raise ValueError(f"Incomplete RLS-redacted reader job evidence: {rrec}")
        entry = run_settled_by_res.get(rrid)
        if (
            entry is None
            or entry.get("outcome") != "succeeded_rls_billing_redacted_reservation_retained"
            or entry.get("actual_bytes_billed") is not None
            or int(entry.get("charged_bytes", 0)) != int(entry.get("effective_reserved_bytes", -1))
            or int(entry.get("charged_bytes", 0)) <= 0
            or rjid not in set(entry.get("job_ids") or [])
        ):
            raise ValueError(
                f"RLS-redacted reader job {rjid} is not backed by full retained reservation {rrid}"
            )
        rls_redacted_ids.add(rjid)
        referenced_job_ids.add(rjid)

    denied_probe_ids = {
        str(j) for j in (acceptance.get("denied_probe_job_ids") or []) if str(j).strip()
    }
    referenced_job_ids.update(denied_probe_ids)

    if not referenced_job_ids:
        raise ValueError("Acceptance contains zero job IDs across all artifacts")
    tele_summary = reconcile_provider_telemetry(
        telemetry,
        referenced_job_ids,
        expected_run_id=expected_run_id,
        rls_redacted_job_ids=rls_redacted_ids,
        denied_probe_job_ids=denied_probe_ids,
    )
    run_settled_bytes = sum(int(e["charged_bytes"]) for e in run_settled_by_res.values())
    run_rls_redacted_bytes = sum(
        int(e["charged_bytes"])
        for e in run_settled_by_res.values()
        if e.get("outcome") == "succeeded_rls_billing_redacted_reservation_retained"
    )
    if tele_summary["confirmed_bytes_billed"] + run_rls_redacted_bytes > run_settled_bytes:
        raise ValueError(
            f"Contradictory spend: provider confirmed {tele_summary['confirmed_bytes_billed']} + "
            f"RLS-redacted reserved {run_rls_redacted_bytes} bytes > ledger settled {run_settled_bytes} bytes "
            f"for run {expected_run_id}"
        )

    # Independently recompute run, Gate 3, & cumulative campaign CAD exposure.
    run_nq = max(
        Decimal(str(run_ledger_meta["non_query_reserve_cad"])),
        Decimal(str(run_ledger_meta.get("non_query_actual_cad", "0.00"))),
    )
    recomputed_run_cad = (
        run_nq
        + bytes_to_cad(
            max(run_settled_bytes, tele_summary["confirmed_bytes_billed"] + run_rls_redacted_bytes)
        )
    ).quantize(Decimal("0.0001"))
    approved_run_cad = Decimal(str(plan["limits"]["approved_budget_cad"]))
    if recomputed_run_cad > approved_run_cad:
        raise ValueError(
            f"Independently recomputed run spend CA${recomputed_run_cad} exceeds approved budget CA${approved_run_cad}"
        )
    if plan["gate"] == "gate_3_fixture_smoke" and recomputed_run_cad > GATE3_MAX_EXPENDITURE_CAD:
        raise ValueError(
            f"Gate 3 spend CA${recomputed_run_cad} exceeds CA${GATE3_MAX_EXPENDITURE_CAD}"
        )

    recomputed_campaign_nq = sum(
        (
            max(
                Decimal(str(r["non_query_reserve_cad"])),
                Decimal(str(r.get("non_query_actual_cad", "0.00"))),
            )
            for r in ledger.get("runs", {}).values()
        ),
        Decimal("0.00"),
    )
    recomputed_campaign_cad = (
        recomputed_campaign_nq + bytes_to_cad(recomputed_settled_bytes)
    ).quantize(Decimal("0.0001"))
    reported_campaign_cad = Decimal(str(ledger.get("total_exposed_cad", "-1")))
    if recomputed_campaign_cad > MAX_EXPENDITURE_CAD or reported_campaign_cad > MAX_EXPENDITURE_CAD:
        raise ValueError(
            f"Cumulative campaign spend CA${recomputed_campaign_cad} exceeds CA${MAX_EXPENDITURE_CAD}"
        )
    if abs(recomputed_campaign_cad - reported_campaign_cad) > Decimal("0.0002"):
        raise ValueError(
            f"Contradictory ledger total_exposed_cad={reported_campaign_cad} != recomputed {recomputed_campaign_cad}"
        )

    g3_runs = {
        rid: r
        for rid, r in ledger.get("runs", {}).items()
        if r.get("gate") == "gate_3_fixture_smoke"
    }
    if g3_runs:
        g3_nq = sum(
            (
                max(
                    Decimal(str(r["non_query_reserve_cad"])),
                    Decimal(str(r.get("non_query_actual_cad", "0.00"))),
                )
                for r in g3_runs.values()
            ),
            Decimal("0.00"),
        )
        g3_bytes = sum(
            int(e["charged_bytes"])
            for e in ledger.get("settled_entries", [])
            if e.get("run_id") in g3_runs
        )
        recomputed_g3_cad = (g3_nq + bytes_to_cad(g3_bytes)).quantize(Decimal("0.0001"))
        if recomputed_g3_cad > GATE3_MAX_EXPENDITURE_CAD:
            raise ValueError(
                f"Independently recomputed cumulative Gate 3 spend CA${recomputed_g3_cad} exceeds CA${GATE3_MAX_EXPENDITURE_CAD}"
            )

    if acceptance.get("cost_summary"):
        cs = acceptance["cost_summary"]
        reported_billed = int(cs.get("total_bytes_billed", -1))
        if reported_billed < tele_summary["total_bytes_billed"]:
            raise ValueError(
                f"Contradictory acceptance cost_summary.total_bytes_billed={reported_billed} "
                f"< telemetry billed={tele_summary['total_bytes_billed']}"
            )
        if (
            cs.get("within_cad_ceiling") is not True
            or Decimal(str(cs.get("conservative_total_cad_at_1_45", "9999"))) > approved_run_cad
        ):
            raise ValueError(
                "Acceptance cost_summary reports budget breach or contradicts approved_budget_cad"
            )

    # 5. Sealed teardown audit bound to approved campaign + actual provider observations (Workstream 3).
    td_embedded_sha = teardown.get("teardown_audit_sha256")
    td_body = {k: v for k, v in teardown.items() if k != "teardown_audit_sha256"}
    if not td_embedded_sha or digest(td_body) != td_embedded_sha:
        raise ValueError("Teardown audit failed teardown_audit_sha256 integrity verification")
    if (
        teardown.get("plan_sha256") != expected_plan_sha
        or teardown.get("run_id") != expected_run_id
    ):
        raise ValueError("Teardown audit plan_sha256 or run_id contradicts approved plan")
    if teardown.get("project_hash") != expected_project_hash:
        raise ValueError("Teardown audit project_hash contradicts approved plan project")
    if teardown.get("run_intent_sha256") != expected_intent_sha:
        raise ValueError("Teardown audit run_intent_sha256 contradicts run-intent.json")
    if teardown.get("zero_residual_confirmed") is not True:
        raise ValueError("Cannot export evidence without verified zero-residual teardown")

    ds_absent = teardown.get("datasets_confirmed_absent") or []
    sa_absent = teardown.get("service_accounts_confirmed_absent") or []
    evaluate_teardown_audit(
        dataset_checks={k: True for k in ds_absent},
        bucket_absent=teardown.get("bucket_confirmed_absent") is True,
        service_account_checks={k: True for k in sa_absent},
        custom_role_deleted=teardown.get("custom_role_confirmed_deleted") is True,
        jobs_terminated_by_principal=teardown.get("jobs_terminated_by_principal") or {},
        provider_observations=teardown.get("provider_observations") or {},
        expected_recorded_job_count=len(set(run_intent.get("recorded_job_ids") or [])),
    )

    output_dir.mkdir(parents=True, exist_ok=False)
    artifacts = {
        "acceptance.json": redact_record(
            acceptance, project_id=project_id, redacted_emails=redacted_emails
        ),
        "jobs-telemetry.json": redact_record(
            telemetry, project_id=project_id, redacted_emails=redacted_emails
        ),
        "expenditure-ledger.json": redact_record(
            ledger, project_id=project_id, redacted_emails=redacted_emails
        ),
        "teardown-audit.json": redact_record(
            teardown, project_id=project_id, redacted_emails=redacted_emails
        ),
    }
    hashes = {}
    for name, payload in artifacts.items():
        body = canonical(payload)
        if project_id and project_id in body:
            raise ValueError(f"Unredacted project_id remained in {name}")
        target = output_dir / name
        target.write_text(body, encoding="utf-8")
        hashes[name] = hashlib.sha256(target.read_bytes()).hexdigest()

    (output_dir / "artifact-sha256.json").write_text(
        canonical(
            {
                "algorithm": "SHA-256",
                "plan_sha256": expected_plan_sha,
                "run_id": expected_run_id,
                "files": hashes,
            }
        ),
        encoding="utf-8",
    )
    return {"exported_files": sorted(hashes), "output_dir": str(output_dir), "status": "exported"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Export sanitized, independently reconciled BigQuery evidence."
    )
    parser.add_argument("--plan", required=True)
    parser.add_argument("--input", required=True)
    parser.add_argument("--teardown-audit", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--redact-email", action="append", default=[])
    args = parser.parse_args(argv)
    result = export_evidence(
        Path(args.plan),
        Path(args.input),
        Path(args.teardown_audit),
        Path(args.output),
        project_id=args.project_id,
        redacted_emails=tuple(args.redact_email),
    )
    print(canonical(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
