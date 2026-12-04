from __future__ import annotations

import json
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from urllib.request import Request, urlopen

from hotel_corporate_features.booking_feature_audit import BookingFeatureAuditService
from hotel_corporate_features.calibration_versioning import (
    CalibrationVersionService,
)
from hotel_corporate_features.config_loader import load_runtime_config
from hotel_corporate_features.http_server import create_http_server
from hotel_corporate_features.pipeline import CorporateHotelRecommendationPipeline

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = PROJECT_ROOT / "configs"
SAMPLE_DIR = PROJECT_ROOT / "sample_data"
REGISTRY = json.loads((CONFIG_DIR / "feature_codec_registry.json").read_text(encoding="utf-8"))

SHARP_PAIRS = [
    (0.9, 1), (1.1, 1), (1.3, 1), (0.7, 1), (1.0, 1), (1.2, 1),
    (-0.9, 0), (-1.1, 0), (-1.3, 0), (-0.7, 0), (-1.0, 0), (-1.2, 0),
]

SHARED_BATCH_ID = "BATCH-MULTI-SHARED-01"
SH_INDEP_BATCH_ID = "BATCH-SH-INDEP-02"
GZ_INDEP_BATCH_ID = "BATCH-GZ-INDEP-03"


def sharp_samples(prefix: str, count: int = 12) -> list[dict]:
    return [
        {"sample_id": f"{prefix}-S{i:02d}", "logit": logit, "label": label}
        for i, (logit, label) in enumerate(SHARP_PAIRS[:count])
    ]


def topology_batches() -> list[dict]:
    """The multi-city shared-batch topology from the task scenario."""
    return [
        {
            "batch_id": SHARED_BATCH_ID,
            "owner_city_code": "SH",
            "shared_city_codes": ["HZ", "NJ"],
            "samples": sharp_samples("SHARED"),
        },
        {
            "batch_id": SH_INDEP_BATCH_ID,
            "owner_city_code": "SH",
            "shared_city_codes": [],
            "samples": sharp_samples("SHIND"),
        },
        {
            "batch_id": GZ_INDEP_BATCH_ID,
            "owner_city_code": "GZ",
            "shared_city_codes": [],
            "samples": sharp_samples("GZOWN"),
        },
    ]


def target_booking_payload(request_id: str, city: str, district: str = "CENTRAL") -> dict:
    """Borderline compliant room whose decision separates city T=0.5 from legacy T=1.65."""
    return {
        "booking_request": {
            "request_id": request_id,
            "employee_id": f"EMP-{city}-T",
            "department_code": "PROC-OPS",
            "city_code": city,
            "city_tier": "tier1",
            "district_code": district,
            "employee_grade": "L2",
            "booking_timestamp": "2026-12-04T10:00:00+08:00",
            "nights": 2,
            "need_breakfast": True,
            "require_vat_invoice": True,
        },
        "candidate_hotels": [
            {
                "schema_version": "v2",
                "hotel_id": f"HTL-{city}-BORDER",
                "room_plan_id": f"PLAN-{city}-BORDER",
                "hotel_name": f"{city}边界校准验证房",
                "city_code": city,
                "district_code": district,
                "chain_group_code": "atour",
                "property_star_rating": 4.0,
                "contract_rate_cny": "620.00",
                "breakfast_tier": "none",
                "breakfast_addon_cny": "0.00",
                "refund_policy_code": "free_anytime",
                "commute_distance_km": 5.8,
                "vat_invoice_supported": True,
                "historical_fulfillment_rate": 0.92,
                "base_compliance_logit": -0.25,
                "historical_impression_position": 3,
                "feature_updated_at": "2026-12-03T22:00:00+08:00",
                "source_schema_version": "v2",
                "is_newly_signed": False,
            }
        ],
    }


def build_scenario_pipeline(tmp_dir: Path) -> CorporateHotelRecommendationPipeline:
    runtime_cfg = load_runtime_config(config_dir=CONFIG_DIR, data_dir=tmp_dir / "data")
    pipeline = CorporateHotelRecommendationPipeline(runtime_cfg)
    pipeline.calibration_service.ingest_calibration_samples({"batches": topology_batches()})
    pipeline.calibration_service.build_version(
        "calib-v2-multicity",
        parent_version_id="calib-v1-global",
        activate=True,
        note="测试用新版多城校准",
    )
    return pipeline


class TestCalibrationRollbackScopeService(unittest.TestCase):
    """Unit tests for lineage-based rollback scope judgment and sample exclusion."""

    def setUp(self) -> None:
        self.service = CalibrationVersionService(
            REGISTRY["calibration"], REGISTRY["calibration_versioning"]
        )
        self.service.ingest_calibration_samples({"batches": topology_batches()})
        self.service.build_version(
            "calib-v2-multicity",
            parent_version_id="calib-v1-global",
            activate=True,
        )

    def test_dry_run_plan_judges_scope_without_mutating_state(self) -> None:
        plan = self.service.plan_rollback_scope(batch_ids=[SHARED_BATCH_ID])
        self.assertEqual(plan.summary()["affected_cities"], 3)
        by_city = {d.city_code: d for d in plan.decisions}

        self.assertTrue(by_city["SH"].affected)
        self.assertEqual(by_city["SH"].role, "sample_owner")
        self.assertEqual(by_city["SH"].disposition, "recalibrate")
        self.assertTrue(by_city["SH"].independent_evidence_valid)
        self.assertEqual(by_city["SH"].independent_sample_count, 12)

        self.assertTrue(by_city["HZ"].affected)
        self.assertEqual(by_city["HZ"].role, "borrower")
        self.assertEqual(by_city["HZ"].disposition, "rollback_baseline")
        self.assertFalse(by_city["HZ"].independent_evidence_valid)

        self.assertEqual(by_city["NJ"].role, "borrower")
        self.assertEqual(by_city["NJ"].disposition, "rollback_baseline")

        self.assertFalse(by_city["GZ"].affected)
        self.assertEqual(by_city["GZ"].disposition, "unchanged")

        # Dry run must not withdraw anything or change the serving calibration.
        self.assertEqual(self.service.withdrawn_sample_ids(), ())
        self.assertEqual(self.service.scope_revision, 0)
        self.assertEqual(self.service.get_city_calibration("HZ").basis, "city_shared_fit")

    def test_withdrawn_samples_are_excluded_from_later_fits(self) -> None:
        seen: list[tuple[str, tuple[str, ...]]] = []

        def spy_recalibrator(city_code: str, samples):
            seen.append((city_code, tuple(s.sample_id for s in samples)))
            return 0.9

        self.service.set_recalibrator(spy_recalibrator)
        plan = self.service.withdraw_batches([SHARED_BATCH_ID], reason="合规撤回")
        self.assertTrue(plan.executed)

        # SH was the only recalibrate disposition; the forced hook records fit inputs.
        sh_call = next(call for call in seen if call[0] == "SH")
        self.assertEqual(set(sh_call[1]), {f"SHIND-S{i:02d}" for i in range(12)})
        self.assertFalse(any(sid.startswith("SHARED-") for sid in sh_call[1]))

        withdrawn = set(self.service.withdrawn_sample_ids())
        self.assertEqual(len(withdrawn), 12)
        self.assertTrue(all(sid.startswith("SHARED-") for sid in withdrawn))

        # A fresh explicit recalibration also never sees withdrawn samples.
        results = self.service.recalibrate_cities(["SH"])
        self.assertTrue(results[0].succeeded)
        self.assertEqual(
            set(results[0].calibration.evidence_sample_ids),
            {f"SHIND-S{i:02d}" for i in range(12)},
        )

    def test_sample_level_withdrawal_marks_batch_partial_and_plans_scope(self) -> None:
        sample_ids = [f"SHARED-S{i:02d}" for i in range(6)]
        plan = self.service.withdraw_sample_ids(sample_ids, reason="部分样本撤回")
        by_city = {d.city_code: d for d in plan.decisions}
        self.assertTrue(by_city["HZ"].affected)
        self.assertEqual(by_city["HZ"].disposition, "rollback_baseline")
        # Only half of the shared batch is withdrawn; the batch is partially withdrawn.
        batch = self.service._batches[SHARED_BATCH_ID]
        self.assertEqual(batch.status, "partially_withdrawn")
        self.assertEqual(len(self.service.withdrawn_sample_ids()), 6)

    def test_two_phase_plan_then_apply(self) -> None:
        plan = self.service.plan_rollback_scope(batch_ids=[SHARED_BATCH_ID])
        self.assertFalse(plan.executed)
        # Dry run must not record the withdrawal yet.
        self.assertEqual(self.service.withdrawn_sample_ids(), ())

        applied = self.service.apply_rollback_plan(plan)
        self.assertTrue(applied.executed)
        # Applying the dry-run plan records the withdrawal and aligns the revision.
        self.assertEqual(len(self.service.withdrawn_sample_ids()), 12)
        self.assertEqual(self.service.scope_revision, applied.scope_revision)
        self.assertEqual(
            self.service.get_city_calibration("HZ").basis,
            "legacy_baseline",
        )
        sh_decision = applied.decision_for("SH")
        self.assertTrue(sh_decision.recalibration_succeeded)
        self.assertEqual(
            sh_decision.resolved_calibration.evidence_batch_ids,
            (SH_INDEP_BATCH_ID,),
        )
        # Applying an already executed plan is idempotent.
        again = self.service.apply_rollback_plan(applied)
        self.assertTrue(again.executed)
        self.assertEqual(again.plan_id, applied.plan_id)

    def test_unknown_batch_raises_key_error(self) -> None:
        with self.assertRaises(KeyError):
            self.service.withdraw_batches(["BATCH-DOES-NOT-EXIST"])

    def test_ingest_payload_shapes(self) -> None:
        svc = CalibrationVersionService(REGISTRY["calibration"], REGISTRY["calibration_versioning"])
        batches = svc.ingest_calibration_samples(
            {
                "owner_city_code": "CD",
                "shared_city_codes": ["CQ"],
                "samples": sharp_samples("CD", 4),
            }
        )
        self.assertEqual(len(batches), 1)
        self.assertEqual(batches[0].owner_city_code, "CD")
        self.assertIn("CQ", batches[0].shared_city_codes)
        # No version built yet: pinning resolves CD to the active version baseline artifact.
        cd_calibration = svc.get_city_calibration("CD")
        self.assertEqual(cd_calibration.basis, "version_baseline")
        self.assertAlmostEqual(cd_calibration.temperature, 1.65, places=4)


class TestCalibrationRecommendationScenario(unittest.TestCase):
    """End-to-end pipeline scenario: withdrawal scope, last-good recovery, audit version binding."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.pipeline = build_scenario_pipeline(self.tmp_dir)
        self.service = self.pipeline.calibration_service

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run_city(self, city: str, stage: str, request_prefix: str = "REQ"):
        payload = target_booking_payload(f"{request_prefix}-{city}-{stage}", city)
        return self.pipeline.run_recommendation(payload)

    def _assert_snapshot_ledger_aligned(self, response) -> None:
        snapshot = response.calibration_snapshot
        self.assertIsNotNone(snapshot)
        self.assertEqual(response.audit_entry.calibration_snapshot_id, snapshot.snapshot_id)
        self.assertEqual(response.audit_entry.calibration_version_id, snapshot.version_id)
        for evaluation in response.evaluation_batch.evaluations:
            self.assertEqual(evaluation.calibration_snapshot_id, snapshot.snapshot_id)
            self.assertEqual(evaluation.calibration_version_id, snapshot.version_id)
        stored = self.pipeline.audit_service.get_audit_entry(response.audit_entry.audit_id)
        self.assertIsNotNone(stored)
        self.assertEqual(stored.calibration_snapshot_id, snapshot.snapshot_id)
        self.assertEqual(stored.calibration_version_id, snapshot.version_id)
        self.assertEqual(
            stored.audit_payload["calibration_versioning"]["calibration_snapshot_id"],
            snapshot.snapshot_id,
        )
        integrity = self.pipeline.audit_service.verify_record_integrity(response.audit_entry.audit_id)
        self.assertTrue(integrity.is_intact)

    def test_scope_scenario_keeps_independent_city_and_stops_borrowers(self) -> None:
        # 1) New version live: every city's calibrated score releases the borderline room.
        before = {city: self._run_city(city, "BEFORE") for city in ("SH", "HZ", "NJ", "GZ")}
        for city, response in before.items():
            self.assertEqual(response.evaluation_batch.eligible_count, 1, city)
            self.assertEqual(response.ranking_result.ranked_rooms[0].hotel_id, f"HTL-{city}-BORDER")
            self._assert_snapshot_ledger_aligned(response)

        sh_before_conf = before["SH"].evaluation_batch.evaluations[0].calibrated_confidence
        self.assertAlmostEqual(
            before["SH"].evaluation_batch.evaluations[0].calibration_temperature, 0.5, places=4
        )

        # 2) One recalibration failure is injected for the independent owner city SH.
        self.service.arm_recalibration_failure("SH", times=1)

        # 3) Withdraw the multi-city shared batch; the service judges and executes scope.
        plan = self.service.withdraw_batches([SHARED_BATCH_ID], reason="多城共用样本合规撤回")
        self.assertEqual(plan.summary()["affected_cities"], 3)
        self.assertEqual(set(plan.recalibrate_cities), {"SH"})
        self.assertEqual(set(plan.rollback_cities), {"HZ", "NJ"})
        self.assertEqual(set(plan.retained_last_good_cities), {"SH"})

        decisions = {d.city_code: d for d in plan.decisions}
        self.assertEqual(decisions["SH"].disposition, "recalibrate")
        self.assertFalse(decisions["SH"].recalibration_succeeded)
        self.assertEqual(decisions["HZ"].resolved_calibration.basis, "legacy_baseline")
        self.assertEqual(decisions["NJ"].resolved_calibration.basis, "legacy_baseline")
        self.assertEqual(decisions["GZ"].disposition, "unchanged")

        # 4) Recommendation resumes: SH keeps its original calibration (last-good),
        #    borrower cities lose the tainted release, independent GZ is untouched.
        after = {city: self._run_city(city, "AFTER") for city in ("SH", "HZ", "NJ", "GZ")}
        for response in after.values():
            self._assert_snapshot_ledger_aligned(response)

        sh_eval = after["SH"].evaluation_batch.evaluations[0]
        self.assertTrue(sh_eval.is_eligible)
        self.assertEqual(sh_eval.calibration_basis, "last_good_retained")
        self.assertAlmostEqual(sh_eval.calibration_temperature, 0.5, places=4)
        self.assertAlmostEqual(sh_eval.calibrated_confidence, sh_before_conf, places=6)
        self.assertEqual(after["SH"].evaluation_batch.eligible_count, 1)

        for city in ("HZ", "NJ"):
            response = after[city]
            self.assertEqual(response.evaluation_batch.evaluation_status, "no_compliant_candidates")
            self.assertEqual(response.evaluation_batch.eligible_count, 0)
            self.assertEqual(response.ranking_result.ranking_status, "empty_eligible_pool")
            self.assertEqual(response.ranking_result.ranked_rooms, ())
            eval_item = response.evaluation_batch.evaluations[0]
            self.assertFalse(eval_item.is_eligible)
            self.assertEqual(eval_item.calibration_basis, "legacy_baseline")
            self.assertAlmostEqual(eval_item.calibration_temperature, 1.65, places=4)
            # The ledger payload preserves the scoped legacy origin for this city.
            stored = self.pipeline.audit_service.get_audit_entry(response.audit_entry.audit_id)
            self.assertEqual(
                stored.audit_payload["calibration_versioning"]["request_city_calibration"][
                    "version_id"
                ],
                "calib-v1-global",
            )

        gz_eval = after["GZ"].evaluation_batch.evaluations[0]
        self.assertTrue(gz_eval.is_eligible)
        self.assertEqual(gz_eval.calibration_basis, "city_independent_fit")
        self.assertEqual(after["GZ"].ranking_result.ranked_rooms[0].hotel_id, "HTL-GZ-BORDER")

        # 5) Failure cleared; supplementary recalibration succeeds on surviving evidence
        #    and its lineage contains no withdrawn sample.
        self.service.clear_recalibration_failures()
        retry_results = self.service.recalibrate_cities(["SH"])
        self.assertTrue(retry_results[0].succeeded)
        self.assertEqual(
            retry_results[0].calibration.evidence_batch_ids, (SH_INDEP_BATCH_ID,)
        )
        sh_retry = self._run_city("SH", "RETRY")
        self._assert_snapshot_ledger_aligned(sh_retry)
        retry_eval = sh_retry.evaluation_batch.evaluations[0]
        self.assertTrue(retry_eval.is_eligible)
        self.assertEqual(retry_eval.calibration_basis, "recalibrated_after_withdrawal")

    def test_successful_recalibration_path_refits_on_remaining_evidence(self) -> None:
        plan = self.service.withdraw_batches([SHARED_BATCH_ID])
        sh_decision = plan.decision_for("SH")
        self.assertTrue(sh_decision.recalibration_succeeded)
        self.assertEqual(sh_decision.resolved_calibration.basis, "recalibrated_after_withdrawal")
        self.assertEqual(
            sh_decision.resolved_calibration.evidence_batch_ids, (SH_INDEP_BATCH_ID,)
        )
        response = self._run_city("SH", "RECAL-OK")
        self._assert_snapshot_ledger_aligned(response)
        eval_item = response.evaluation_batch.evaluations[0]
        self.assertTrue(eval_item.is_eligible)
        self.assertEqual(eval_item.calibration_basis, "recalibrated_after_withdrawal")

    def test_full_legacy_rollback_would_regress_independent_city(self) -> None:
        """Naive whole-version rollback to old baseline makes SH miss its bookable room."""
        before = self._run_city("SH", "V2")
        self.assertTrue(before.evaluation_batch.evaluations[0].is_eligible)

        self.pipeline.activate_calibration_version("calib-v1-global")
        legacy_response = self._run_city("SH", "LEGACY")
        self._assert_snapshot_ledger_aligned(legacy_response)
        self.assertEqual(legacy_response.audit_entry.calibration_version_id, "calib-v1-global")
        legacy_eval = legacy_response.evaluation_batch.evaluations[0]
        self.assertFalse(legacy_eval.is_eligible)
        self.assertAlmostEqual(legacy_eval.calibration_temperature, 1.65, places=4)
        self.assertLess(legacy_eval.calibrated_confidence, 0.55)

    def test_concurrent_version_switch_and_recommendation_always_share_one_version(self) -> None:
        """Concurrent 换版 + 推荐: each response's rooms and ledger pin the same snapshot."""
        # A second sharp city version gives an observably different SH decision than legacy.
        self.service.build_version(
            "calib-v2-sharp", parent_version_id="calib-v1-global", activate=True
        )
        errors: list[BaseException] = []
        responses: list = []
        responses_lock = threading.Lock()
        barrier = threading.Barrier(7)
        stop_switch = threading.Event()

        def worker(worker_id: int) -> None:
            barrier.wait()
            try:
                for index in range(6):
                    payload = target_booking_payload(
                        f"REQ-CONC-{worker_id}-{index}", "SH"
                    )
                    response = self.pipeline.run_recommendation(payload)
                    with responses_lock:
                        responses.append(response)
            except BaseException as exc:  # noqa: BLE001 - surface any thread failure
                errors.append(exc)

        def switcher() -> None:
            barrier.wait()
            tick = 0
            try:
                # Keep switching for the whole recommendation window so pins race
                # with live version activation rather than finishing beforehand.
                while not stop_switch.is_set():
                    version = "calib-v1-global" if tick % 2 == 0 else "calib-v2-sharp"
                    self.pipeline.activate_calibration_version(version)
                    tick += 1
                    time.sleep(0.002)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(wid,)) for wid in range(6)]
        switch_thread = threading.Thread(target=switcher)
        for thread in threads:
            thread.start()
        switch_thread.start()
        for thread in threads:
            thread.join(timeout=60)
        stop_switch.set()
        switch_thread.join(timeout=10)

        self.assertEqual(errors, [], msg=f"concurrent errors: {errors!r}")
        self.assertEqual(len(responses), 36)

        observed_versions: set[str] = set()
        for response in responses:
            snapshot = response.calibration_snapshot
            self.assertIsNotNone(snapshot)
            observed_versions.add(snapshot.version_id)
            self.assertEqual(response.audit_entry.calibration_snapshot_id, snapshot.snapshot_id)
            self.assertEqual(response.audit_entry.calibration_version_id, snapshot.version_id)
            sh_eval = response.evaluation_batch.evaluations[0]
            self.assertEqual(sh_eval.calibration_snapshot_id, snapshot.snapshot_id)
            self.assertEqual(sh_eval.calibration_version_id, snapshot.version_id)
            city_cal = snapshot.calibration_for("SH")
            self.assertAlmostEqual(sh_eval.calibration_temperature, city_cal.temperature, places=4)
            stored = self.pipeline.audit_service.get_audit_entry(response.audit_entry.audit_id)
            self.assertIsNotNone(stored)
            self.assertEqual(stored.calibration_snapshot_id, snapshot.snapshot_id)
            self.assertEqual(stored.calibration_version_id, snapshot.version_id)
            # Room retention must agree with the pinned threshold/confidence.
            self.assertEqual(
                sh_eval.is_eligible,
                (
                    not sh_eval.ood_rejected
                    and not sh_eval.policy_violations
                    and sh_eval.calibrated_confidence >= city_cal.min_confidence_to_pass
                ),
            )

        # The switcher actually moved the active pointer while recommendations ran.
        self.assertIn("calib-v1-global", observed_versions)
        self.assertIn("calib-v2-sharp", observed_versions)


class TestCalibrationHTTPAndScenarioSample(unittest.TestCase):
    """HTTP API roundtrip and the shipped scenario sample file."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.pipeline = build_scenario_pipeline(self.tmp_dir)
        self.server = create_http_server(self.pipeline, host="127.0.0.1", port=0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self._tmp.cleanup()

    def _get(self, path: str) -> dict:
        with urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=5) as response:
            return json.loads(response.read().decode("utf-8"))

    def _post(self, path: str, payload: dict) -> dict:
        request = Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urlopen(request, timeout=10) as response:
            return json.loads(response.read().decode("utf-8"))

    def test_http_calibration_endpoints_withdraw_and_rank_bind_same_version(self) -> None:
        # Status snapshot reflects the scenario version built in setUp.
        snapshot = self._get("/api/v1/calibration/snapshot")
        self.assertEqual(snapshot["calibration_version_id"], "calib-v2-multicity")

        plan = self._post(
            "/api/v1/calibration/rollback/plan",
            {"batch_ids": [SHARED_BATCH_ID], "reason": "http dry run"},
        )
        self.assertEqual(plan["summary"]["affected_cities"], 3)

        withdrawal = self._post(
            "/api/v1/calibration/withdraw",
            {
                "batch_ids": [SHARED_BATCH_ID],
                "reason": "HTTP 撤回",
                "inject_recalibration_failure_cities": ["SH"],
            },
        )
        self.assertEqual(withdrawal["rollback_plan"]["summary"]["rollback_baseline_cities"], 2)
        self.assertEqual(withdrawal["snapshot"]["scope_revision"], 1)

        hz_rank = self._post(
            "/api/v1/recommendations/rank", target_booking_payload("REQ-HTTP-HZ", "HZ")
        )
        self.assertEqual(hz_rank["evaluation"]["evaluation_status"], "no_compliant_candidates")
        self.assertEqual(hz_rank["ranking"]["ranking_status"], "empty_eligible_pool")
        self.assertEqual(
            hz_rank["evaluation"]["evaluations"][0]["calibration_basis"], "legacy_baseline"
        )
        self.assertEqual(
            hz_rank["audit"]["calibration_version_id"], "calib-v2-multicity"
        )
        self.assertEqual(
            hz_rank["evaluation"]["evaluations"][0]["calibration_snapshot_id"],
            hz_rank["audit"]["calibration_snapshot_id"],
        )

        sh_rank = self._post(
            "/api/v1/recommendations/rank", target_booking_payload("REQ-HTTP-SH", "SH")
        )
        self.assertEqual(sh_rank["evaluation"]["eligible_count"], 1)
        self.assertEqual(
            sh_rank["evaluation"]["evaluations"][0]["calibration_basis"], "last_good_retained"
        )

        records = self._get("/api/v1/audit/records?limit=50")
        self.assertGreaterEqual(records["count"], 2)
        for record in records["records"]:
            self.assertIn("calibration_version_id", record)
            self.assertIn("calibration_snapshot_id", record)

        plans = self._get("/api/v1/calibration/plans?limit=10")
        self.assertGreaterEqual(plans["count"], 1)

    def test_shipped_scenario_sample_file_runs_complete_workflow(self) -> None:
        scenario = json.loads(
            (SAMPLE_DIR / "calibration_rollback_scenario.json").read_text(encoding="utf-8")
        )
        # Use a fresh pipeline so the shipped file's own topology drives the run.
        runtime_cfg = load_runtime_config(
            config_dir=CONFIG_DIR, data_dir=self.tmp_dir / "scenario_data"
        )
        pipeline = CorporateHotelRecommendationPipeline(runtime_cfg)
        report = pipeline.run_calibration_rollback_scenario(scenario)

        plan = report["rollback_plan"]
        self.assertEqual(plan["summary"]["affected_cities"], 3)
        self.assertEqual(set(plan["recalibrate_cities"]), {"SH"})
        self.assertEqual(set(plan["rollback_cities"]), {"HZ", "NJ"})
        self.assertEqual(set(plan["retained_last_good_cities"]), {"SH"})

        for stage in ("before_withdrawal", "after_withdrawal", "after_recalibration_retry"):
            rows = report["stages"][stage]
            self.assertEqual(len(rows), 4)
            for row in rows:
                self.assertTrue(row["version_matches_audit"], msg=f"{stage}:{row['city_code']}")

        before = {row["city_code"]: row for row in report["stages"]["before_withdrawal"]}
        for city in ("SH", "HZ", "NJ", "GZ"):
            self.assertEqual(before[city]["eligible_count"], 1)

        after = {row["city_code"]: row for row in report["stages"]["after_withdrawal"]}
        self.assertEqual(after["SH"]["eligible_count"], 1)
        self.assertEqual(after["GZ"]["eligible_count"], 1)
        self.assertEqual(after["HZ"]["eligible_count"], 0)
        self.assertEqual(after["NJ"]["eligible_count"], 0)

        retry = {row["city_code"]: row for row in report["stages"]["after_recalibration_retry"]}
        self.assertEqual(retry["SH"]["eligible_count"], 1)
        sh_eval = next(
            eval_item
            for eval_item in retry["SH"]["evaluations"]
            if eval_item["hotel_id"] == "HTL-SH-CALIB-BORDER"
        )
        self.assertEqual(sh_eval["calibration_basis"], "recalibrated_after_withdrawal")


class TestCalibrationDefaultBackwardCompatibility(unittest.TestCase):
    """Without any calibration version data, recommendations keep the config-default calibration."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.pipeline = CorporateHotelRecommendationPipeline(
            load_runtime_config(config_dir=CONFIG_DIR, data_dir=Path(self._tmp.name) / "data")
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_default_snapshot_uses_registry_temperature_and_binds_audit(self) -> None:
        response = self.pipeline.run_recommendation(
            target_booking_payload("REQ-DEFAULT-SH", "SH")
        )
        snapshot = response.calibration_snapshot
        self.assertEqual(snapshot.version_id, "calib-v1-global")
        self.assertAlmostEqual(snapshot.baseline_temperature, 1.65, places=4)
        self.assertEqual(response.audit_entry.calibration_version_id, "calib-v1-global")
        evaluation = response.evaluation_batch.evaluations[0]
        self.assertEqual(evaluation.calibration_version_id, "calib-v1-global")
        self.assertEqual(evaluation.calibration_snapshot_id, snapshot.snapshot_id)
        # The tuned borderline room fails under the default legacy temperature (0.529 < 0.55).
        self.assertFalse(evaluation.is_eligible)


class TestAuditLedgerCalibrationMigration(unittest.TestCase):
    """Old audit databases must gain calibration binding columns without losing rows."""

    def test_legacy_schema_is_migrated_and_old_rows_remain_readable(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "legacy_audit.sqlite3"
            connection = sqlite3.connect(str(db_path))
            connection.executescript(
                """
                CREATE TABLE booking_audit_ledger (
                    audit_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, employee_id TEXT NOT NULL,
                    city_code TEXT NOT NULL, policy_bundle_version TEXT NOT NULL, matched_rule_id TEXT NOT NULL,
                    matched_rule_version TEXT NOT NULL, has_policy_overlap_conflict INTEGER NOT NULL,
                    codec_code_version TEXT NOT NULL, feature_config_hash TEXT NOT NULL,
                    evaluation_status TEXT NOT NULL, ranking_status TEXT NOT NULL, total_candidates INTEGER NOT NULL,
                    eligible_count INTEGER NOT NULL, fallback_count INTEGER NOT NULL,
                    ood_rejected_count INTEGER NOT NULL, top_hotel_id TEXT, top_room_plan_id TEXT,
                    payload_sha256 TEXT NOT NULL, recorded_at TEXT NOT NULL, audit_payload_json TEXT NOT NULL
                );
                INSERT INTO booking_audit_ledger (
                    audit_id, request_id, employee_id, city_code, policy_bundle_version,
                    matched_rule_id, matched_rule_version, has_policy_overlap_conflict,
                    codec_code_version, feature_config_hash, evaluation_status, ranking_status,
                    total_candidates, eligible_count, fallback_count, ood_rejected_count,
                    payload_sha256, recorded_at, audit_payload_json
                ) VALUES (
                    'AUD-OLD-1', 'REQ-OLD', 'EMP-1', 'SHA', 'corp-policy-2026.11',
                    'POL-T1-2026H2', '2026.07', 0, 'codec-2.4.0', 'hash', 'ok', 'ok',
                    1, 1, 0, 0, 'sha', '2026-11-01T00:00:00+00:00', '{}'
                );
                """
            )
            connection.commit()
            connection.close()

            service = BookingFeatureAuditService(db_path)  # runs migration
            columns = {
                row[1]
                for row in sqlite3.connect(str(db_path)).execute(
                    "PRAGMA table_info(booking_audit_ledger)"
                )
            }
            self.assertTrue(
                {"calibration_version_id", "calibration_scope_revision", "calibration_snapshot_id"}
                <= columns
            )
            old_entry = service.get_audit_entry("AUD-OLD-1")
            self.assertIsNotNone(old_entry)
            self.assertEqual(old_entry.request_id, "REQ-OLD")
            self.assertIsNone(old_entry.calibration_version_id)
            # Re-opening must be idempotent and keep working.
            BookingFeatureAuditService(db_path)
            self.assertEqual(len(service.list_audit_entries(limit=10)), 1)


if __name__ == "__main__":
    unittest.main()
