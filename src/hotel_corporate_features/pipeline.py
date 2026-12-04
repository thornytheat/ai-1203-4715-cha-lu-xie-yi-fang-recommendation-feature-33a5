from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any, Iterable, Sequence

from hotel_corporate_features.booking_feature_audit import (
    AtomicExportResult,
    BookingAuditEntry,
    BookingFeatureAuditService,
)
from hotel_corporate_features.calibration_versioning import (
    CalibrationSnapshot,
    CalibrationVersionService,
    RollbackScopePlan,
)
from hotel_corporate_features.cold_property_fallback import (
    ColdPropertyFallbackService,
    ResolvedFeatureBundle,
)
from hotel_corporate_features.compliance_score_eval import (
    ComplianceEvaluationBatch,
    ComplianceScoreEvalService,
)
from hotel_corporate_features.config_loader import RuntimeConfig
from hotel_corporate_features.encoder_compat_layer import EncoderCompatLayerService
from hotel_corporate_features.hotel_feature_vault import (
    HotelFeatureRecord,
    HotelFeatureVaultService,
    VaultQueryFilter,
)
from hotel_corporate_features.room_bundle_ranker import (
    RoomBundleRankerService,
    RoomRankingResult,
)
from hotel_corporate_features.travel_policy_codec import (
    PolicyResolutionResult,
    TravelPolicyCodecService,
)


@dataclass(frozen=True)
class RecommendationWorkflowResponse:
    """Aggregated response across all 7 corporate hotel feature modules."""

    policy_resolution: PolicyResolutionResult
    resolved_bundles: tuple[ResolvedFeatureBundle, ...]
    evaluation_batch: ComplianceEvaluationBatch
    ranking_result: RoomRankingResult
    audit_entry: BookingAuditEntry
    calibration_snapshot: CalibrationSnapshot | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.policy_resolution.context.request_id,
            "policy_resolution": self.policy_resolution.to_dict(),
            "feature_resolution_summary": {
                "codec_code_version": self.audit_entry.codec_code_version,
                "feature_config_hash": self.audit_entry.feature_config_hash,
                "candidate_count": len(self.resolved_bundles),
                "fallback_count": self.audit_entry.fallback_count,
                "schema_versions": sorted(
                    {bundle.record.source_schema_version for bundle in self.resolved_bundles}
                ),
                "excluded_future_events_total": sum(
                    bundle.fallback_trace.excluded_future_events_count
                    for bundle in self.resolved_bundles
                ),
            },
            "calibration_versioning": (
                self.calibration_snapshot.to_dict() if self.calibration_snapshot is not None else None
            ),
            "evaluation": self.evaluation_batch.to_dict(),
            "ranking": self.ranking_result.to_dict(),
            "audit": {
                "audit_id": self.audit_entry.audit_id,
                "payload_sha256": self.audit_entry.payload_sha256,
                "recorded_at": self.audit_entry.recorded_at,
                "policy_bundle_version": self.audit_entry.policy_bundle_version,
                "matched_rule_id": self.audit_entry.matched_rule_id,
                "feature_config_hash": self.audit_entry.feature_config_hash,
                "calibration_version_id": self.audit_entry.calibration_version_id,
                "calibration_scope_revision": self.audit_entry.calibration_scope_revision,
                "calibration_snapshot_id": self.audit_entry.calibration_snapshot_id,
            },
        }


class CorporateHotelRecommendationPipeline:
    """Orchestrates policy decoding, WAL vault, compat encoding, fallback, eval, ranking, audit."""

    def __init__(self, runtime_config: RuntimeConfig) -> None:
        self._config = runtime_config
        self.policy_codec = TravelPolicyCodecService(runtime_config.policy_rules)
        self.feature_vault = HotelFeatureVaultService(
            db_path=runtime_config.vault_db_path,
            column_map=runtime_config.codec_registry.get("v1_to_v2_column_map"),
        )
        self.encoder_layer = EncoderCompatLayerService(runtime_config.codec_registry)
        self.fallback_service = ColdPropertyFallbackService(
            runtime_config.codec_registry.get("fallback_priors")
        )
        self.compliance_eval = ComplianceScoreEvalService(
            runtime_config.codec_registry.get("calibration")
        )
        self.calibration_service = CalibrationVersionService(
            runtime_config.codec_registry.get("calibration"),
            runtime_config.codec_registry.get("calibration_versioning"),
        )
        # Descriptive aliases for callers that think of the component as the calibration manager.
        self.calibration_manager = self.calibration_service
        self.calibration_rollback_service = self.calibration_service
        self.ranker = RoomBundleRankerService(
            runtime_config.codec_registry.get("fusion_ranking")
        )
        self.audit_service = BookingFeatureAuditService(runtime_config.audit_db_path)

    @property
    def runtime_config(self) -> RuntimeConfig:
        return self._config

    def ingest_jsonl_historical_events(self, jsonl_path: str | Path) -> int:
        path = Path(jsonl_path)
        records: list[dict[str, Any]] = []
        with path.open("r", encoding="utf-8") as handle:
            for raw_line in handle:
                stripped = raw_line.strip()
                if stripped:
                    records.append(json.loads(stripped))
        ingested = self.feature_vault.ingest_historical_events(records)
        return len(ingested)

    def store_hotel_features(self, raw_records: Iterable[dict[str, Any]]) -> list[HotelFeatureRecord]:
        return self.feature_vault.upsert_hotel_features(raw_records)

    def validate_policy_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        override_windows = payload.get("policy_windows")
        request_ctx = payload.get("booking_request") or payload
        result = self.policy_codec.resolve_booking_context(
            request_ctx,
            override_windows=override_windows,
        )
        return result.to_dict()

    def run_recommendation(
        self,
        payload: dict[str, Any],
        *,
        enable_ips_debias: bool = True,
    ) -> RecommendationWorkflowResponse:
        """Execute full 7-module workflow for a corporate hotel booking request payload."""
        booking_request = payload.get("booking_request") or payload
        override_windows = payload.get("policy_windows")
        policy_result = self.policy_codec.resolve_booking_context(
            booking_request,
            override_windows=override_windows,
        )
        context = policy_result.context

        if payload.get("historical_events"):
            self.feature_vault.ingest_historical_events(payload["historical_events"])

        candidate_records: Sequence[HotelFeatureRecord]
        if "candidate_hotels" in payload:
            raw_candidates = payload.get("candidate_hotels") or []
            if raw_candidates:
                candidate_records = self.feature_vault.upsert_hotel_features(raw_candidates)
            else:
                candidate_records = []
        else:
            candidate_records = self.feature_vault.query_hotel_features(
                VaultQueryFilter(
                    city_code=context.city_code,
                    district_code=payload.get("filter_district_code"),
                    include_newly_signed=True,
                    limit=int(payload.get("candidate_limit", 100)),
                )
            )

        encoded_vectors = self.encoder_layer.encode_batch(candidate_records)
        historical_events = self.feature_vault.load_historical_events(city_code=context.city_code)
        resolved_bundles = self.fallback_service.resolve_batch(
            records=candidate_records,
            encoded_vectors=encoded_vectors,
            historical_events=historical_events,
            as_of_timestamp=context.booking_timestamp,
        )

        # Pin ONE immutable calibration version for the whole decision: every room
        # evaluation, the ranking gate, and the audit ledger share this snapshot so a
        # concurrent version switch can never make room retention and the ledger disagree.
        calibration_snapshot = self.calibration_service.pin_snapshot(
            request_id=context.request_id
        )
        evaluation_batch = self.compliance_eval.evaluate_batch(
            context,
            resolved_bundles,
            calibration_snapshot=calibration_snapshot,
        )
        ranking_result = self.ranker.rank_eligible_rooms(
            context,
            evaluation_batch.evaluations,
            enable_ips_debias=enable_ips_debias,
        )
        audit_entry = self.audit_service.record_decision(
            policy_result=policy_result,
            resolved_bundles=resolved_bundles,
            evaluation_batch=evaluation_batch,
            ranking_result=ranking_result,
            cache_stats=self.encoder_layer.cache_stats(),
            calibration_snapshot=calibration_snapshot,
        )
        return RecommendationWorkflowResponse(
            policy_resolution=policy_result,
            resolved_bundles=tuple(resolved_bundles),
            evaluation_batch=evaluation_batch,
            ranking_result=ranking_result,
            audit_entry=audit_entry,
            calibration_snapshot=calibration_snapshot,
        )

    def export_audit_snapshot(
        self,
        output_path: str | Path,
        *,
        request_id: str | None = None,
        limit: int = 500,
    ) -> AtomicExportResult:
        return self.audit_service.export_atomic_json_snapshot(
            output_path=output_path,
            request_id=request_id,
            limit=limit,
        )

    # ------------------------------------------------------------------ calibration versioning

    def ingest_calibration_samples(self, payload: dict[str, Any] | list[Any]) -> list[Any]:
        """Register calibration sample batch(es) with city ownership and sharing lineage."""
        return self.calibration_service.ingest_calibration_samples(payload)

    def register_calibration_batch(self, batch: Any) -> Any:
        return self.calibration_service.register_batch(batch)

    def build_calibration_version(
        self,
        version_id: str,
        *,
        parent_version_id: str | None = None,
        activate: bool = False,
        note: str = "",
    ) -> Any:
        return self.calibration_service.build_version(
            version_id,
            parent_version_id=parent_version_id,
            activate=activate,
            note=note,
        )

    def activate_calibration_version(self, version_id: str) -> Any:
        """Switch the active calibration version (换版)."""
        return self.calibration_service.activate_version(version_id)

    switch_calibration_version = activate_calibration_version

    def register_baseline_calibration_version(self, version_id: str, **kwargs: Any) -> Any:
        return self.calibration_service.register_baseline_version(version_id, **kwargs)

    def calibration_snapshot(self) -> CalibrationSnapshot:
        return self.calibration_service.pin_snapshot()

    def plan_calibration_rollback(
        self,
        *,
        batch_ids: Sequence[str] | None = None,
        sample_ids: Sequence[str] | None = None,
        reason: str = "dry-run rollback scope assessment",
    ) -> RollbackScopePlan:
        """Ask the service to judge the per-city rollback scope for recalled samples."""
        return self.calibration_service.plan_rollback_scope(
            batch_ids=batch_ids,
            sample_ids=sample_ids,
            reason=reason,
        )

    # Entry-name aliases for the rollback-scope judgment.
    judge_calibration_rollback_scope = plan_calibration_rollback
    determine_calibration_rollback_scope = plan_calibration_rollback

    def withdraw_calibration_batches(
        self,
        batch_ids: Sequence[str],
        *,
        reason: str = "多城共用校准样本撤回",
        apply: bool = True,
    ) -> RollbackScopePlan:
        """Withdraw shared batches and let the service determine and execute rollback scope."""
        return self.calibration_service.withdraw_batches(
            batch_ids, reason=reason, apply=apply
        )

    def withdraw_calibration_samples(
        self,
        sample_ids: Sequence[str],
        *,
        reason: str = "校准样本撤回",
        apply: bool = True,
    ) -> RollbackScopePlan:
        return self.calibration_service.withdraw_sample_ids(
            sample_ids, reason=reason, apply=apply
        )

    def recalibrate_cities(
        self,
        city_codes: Sequence[str] | None = None,
        *,
        raise_on_error: bool = False,
    ) -> list[Any]:
        """Run supplementary recalibration; failed cities keep their previous good result."""
        return self.calibration_service.recalibrate_cities(
            city_codes, raise_on_error=raise_on_error
        )

    def arm_calibration_recalibration_failure(self, city_code: str, **kwargs: Any) -> None:
        self.calibration_service.arm_recalibration_failure(city_code, **kwargs)

    def clear_calibration_recalibration_failures(self, city_code: str | None = None) -> None:
        self.calibration_service.clear_recalibration_failures(city_code)

    def calibration_status(self) -> dict[str, Any]:
        return self.calibration_service.status_summary()

    def run_calibration_rollback_scenario(self, scenario: dict[str, Any]) -> dict[str, Any]:
        """Execute the full recalled-shared-batch scenario from a JSON scenario spec.

        Sequence: ingest batches -> (optionally register legacy version) -> build and
        activate the new version -> recommend before withdrawal -> arm recalibration
        failures -> withdraw (scope judgment + scoped rollback/recalibration) ->
        recommend after -> clear failures and retry recalibration -> recommend retry.
        """
        svc = self.calibration_service
        report: dict[str, Any] = {"scenario_id": scenario.get("scenario_id"), "stages": {}}

        batches = scenario.get("batches") or []
        if batches:
            svc.ingest_calibration_samples({"batches": batches})

        legacy = scenario.get("legacy_version")
        if isinstance(legacy, dict) and legacy.get("version_id"):
            svc.register_baseline_version(
                str(legacy["version_id"]),
                parent_version_id=legacy.get("parent_version_id"),
                baseline_temperature=legacy.get("temperature"),
                baseline_min_confidence=legacy.get("min_confidence_to_pass"),
                note=str(legacy.get("note", "旧版全局校准")),
                activate=True,
            )

        new_version = scenario.get("new_version") or {}
        new_version_id = str(new_version.get("version_id", "calib-v2-scenario"))
        svc.build_version(
            new_version_id,
            parent_version_id=new_version.get("parent_version_id") or (
                legacy.get("version_id") if isinstance(legacy, dict) else None
            ),
            activate=True,
            note=str(new_version.get("note", "新版城市校准")),
        )

        def _run_stage(stage_name: str, payloads: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
            stage_results: list[dict[str, Any]] = []
            for payload in payloads:
                response = self.run_recommendation(payload)
                eval_dicts = [item.to_dict() for item in response.evaluation_batch.evaluations]
                eval_snapshot_ids = {
                    item.calibration_snapshot_id
                    for item in response.evaluation_batch.evaluations
                    if item.calibration_snapshot_id
                }
                eval_version_ids = {
                    item.calibration_version_id
                    for item in response.evaluation_batch.evaluations
                    if item.calibration_version_id
                }
                audit_snapshot_id = response.audit_entry.calibration_snapshot_id
                audit_version = response.audit_entry.calibration_version_id
                snapshot = response.calibration_snapshot
                stage_results.append(
                    {
                        "request_id": response.policy_resolution.context.request_id,
                        "city_code": response.policy_resolution.context.city_code,
                        "calibration_version_id": snapshot.version_id if snapshot else audit_version,
                        "calibration_scope_revision": snapshot.scope_revision if snapshot else None,
                        "calibration_snapshot_id": snapshot.snapshot_id if snapshot else audit_snapshot_id,
                        "audit_calibration_version_id": audit_version,
                        "audit_calibration_snapshot_id": audit_snapshot_id,
                        "evaluation_snapshot_ids": sorted(eval_snapshot_ids),
                        "evaluation_version_ids": sorted(eval_version_ids),
                        "version_matches_audit": (
                            eval_snapshot_ids <= {audit_snapshot_id}
                            and (snapshot is None or snapshot.snapshot_id == audit_snapshot_id)
                            and eval_version_ids <= {audit_version}
                        ),
                        "evaluation_status": response.evaluation_batch.evaluation_status,
                        "eligible_count": response.evaluation_batch.eligible_count,
                        "ranked_hotel_ids": [
                            room.hotel_id for room in response.ranking_result.ranked_rooms
                        ],
                        "evaluations": eval_dicts,
                        "audit_id": response.audit_entry.audit_id,
                    }
                )
            report["stages"][stage_name] = stage_results
            return stage_results

        _run_stage("before_withdrawal", scenario.get("before_recommendations") or scenario.get("recommendations") or [])

        for city_code in scenario.get("inject_recalibration_failure_cities") or []:
            svc.arm_recalibration_failure(
                str(city_code),
                times=int(scenario.get("recalibration_failure_times", 1)),
                message=scenario.get("recalibration_failure_message"),
            )

        withdrawal = scenario.get("withdrawal") or {}
        withdrawal_batch_ids = list(withdrawal.get("batch_ids") or [])
        withdrawal_sample_ids = list(withdrawal.get("sample_ids") or [])
        if withdrawal_batch_ids:
            plan = svc.withdraw_batches(
                withdrawal_batch_ids,
                reason=str(withdrawal.get("reason", "多城共用校准样本撤回")),
                apply=bool(withdrawal.get("apply", True)),
            )
        elif withdrawal_sample_ids:
            plan = svc.withdraw_sample_ids(
                withdrawal_sample_ids,
                reason=str(withdrawal.get("reason", "校准样本撤回")),
                apply=bool(withdrawal.get("apply", True)),
            )
        else:
            recent_plans = svc.list_plans(limit=1)
            plan = recent_plans[0] if recent_plans else None
        report["rollback_plan"] = plan.to_dict() if plan is not None else None

        _run_stage(
            "after_withdrawal",
            scenario.get("after_withdrawal_recommendations")
            or scenario.get("recommendations")
            or [],
        )

        if scenario.get("retry_recalibration", True) and plan is not None:
            svc.clear_recalibration_failures()
            retry_results = svc.recalibrate_cities(list(plan.recalibrate_cities))
            report["recalibration_retry"] = [item.to_dict() for item in retry_results]
            _run_stage(
                "after_recalibration_retry",
                scenario.get("after_retry_recommendations")
                or scenario.get("after_withdrawal_recommendations")
                or scenario.get("recommendations")
                or [],
            )

        report["calibration_status"] = svc.status_summary()
        return report

    def health_summary(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "service": "hotel_corporate_features",
            "policy_bundle_version": self.policy_codec.policy_bundle_version,
            "codec_code_version": self.encoder_layer.codec_code_version,
            "feature_config_hash": self.encoder_layer.active_config_hash,
            "vault_journal_mode": self.feature_vault.journal_mode(),
            "audit_journal_mode": self.audit_service.journal_mode(),
            "cache_stats": self.encoder_layer.cache_stats().to_dict(),
            "calibration_active_version_id": self.calibration_service.active_version_id,
            "calibration_scope_revision": self.calibration_service.scope_revision,
        }
