"""合规校准换版（calibration version switching）契约。

围绕「多城共用校准样本撤回」场景，提供：

- :class:`CalibrationSample` / :class:`CalibrationSampleBatch`：带城市归属与
  共享借用关系的校准样本批次；
- :class:`CityCalibration`：单个城市在某个校准版本下实际生效的温度/门槛工件，
  并携带证据血缘（evidence lineage）；
- :class:`CalibrationVersionManifest`：不可变校准版本清单（含父版本即旧版）；
- :class:`RollbackScopeDecision` / :class:`RollbackScopePlan`：服务对回退范围的
  逐城判定结果；
- :class:`CalibrationSnapshot`：一次推荐内钉住的不可变校准版本快照，保证房型
  去留与审计台账对应同一版。
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any, Sequence


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _as_tuple_str(values: Sequence[Any] | None) -> tuple[str, ...]:
    if not values:
        return ()
    return tuple(str(item) for item in values)


def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class CalibrationSample:
    """单条温度缩放校准样本（验证 logit + 0/1 标签）。"""

    sample_id: str
    logit: float
    label: int
    batch_id: str = ""
    owner_city_code: str = ""
    note: str = ""

    @classmethod
    def from_dict(
        cls,
        raw: dict[str, Any],
        *,
        batch_id: str = "",
        owner_city_code: str = "",
    ) -> "CalibrationSample":
        return cls(
            sample_id=str(raw["sample_id"] if raw.get("sample_id") is not None else raw.get("id", "")),
            logit=float(raw.get("logit", raw.get("validation_logit", 0.0))),
            label=_as_int(raw.get("label", raw.get("y", 0))),
            batch_id=str(raw.get("batch_id") or batch_id),
            owner_city_code=str(raw.get("owner_city_code") or owner_city_code),
            note=str(raw.get("note", "") or ""),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_id": self.sample_id,
            "logit": round(float(self.logit), 6),
            "label": int(self.label),
            "batch_id": self.batch_id,
            "owner_city_code": self.owner_city_code,
            "note": self.note,
        }


@dataclass(frozen=True)
class CalibrationSampleBatch:
    """一批校准样本：``owner_city_code`` 为样本所在城市，``shared_city_codes`` 为借用城市。"""

    batch_id: str
    owner_city_code: str
    samples: tuple[CalibrationSample, ...]
    shared_city_codes: tuple[str, ...] = field(default_factory=tuple)
    status: str = "active"  # active | partially_withdrawn | withdrawn
    created_at: str | None = None
    withdrawn_at: str | None = None
    withdraw_reason: str | None = None

    @property
    def sample_ids(self) -> tuple[str, ...]:
        return tuple(sample.sample_id for sample in self.samples)

    @property
    def all_city_codes(self) -> tuple[str, ...]:
        cities = [self.owner_city_code, *self.shared_city_codes]
        seen: list[str] = []
        for city in cities:
            if city and city not in seen:
                seen.append(city)
        return tuple(seen)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "CalibrationSampleBatch":
        batch_id = str(raw.get("batch_id") or raw.get("id") or "")
        owner_city = str(raw.get("owner_city_code") or raw.get("city_code") or "")
        shared = _as_tuple_str(raw.get("shared_city_codes") or raw.get("shared_by_cities") or raw.get("borrower_city_codes"))
        raw_samples = raw.get("samples") or raw.get("calibration_samples") or []
        if not isinstance(raw_samples, list):
            raise ValueError(f"Calibration batch {batch_id!r} requires a 'samples' list")
        samples = tuple(
            CalibrationSample.from_dict(item, batch_id=batch_id, owner_city_code=owner_city)
            for item in raw_samples
            if isinstance(item, dict)
        )
        return cls(
            batch_id=batch_id,
            owner_city_code=owner_city,
            samples=samples,
            shared_city_codes=shared,
            status=str(raw.get("status", "active")),
            created_at=raw.get("created_at") or utc_now_iso(),
            withdrawn_at=raw.get("withdrawn_at"),
            withdraw_reason=raw.get("withdraw_reason"),
        )

    def with_status(self, status: str, *, reason: str | None = None, at: str | None = None) -> "CalibrationSampleBatch":
        return replace(
            self,
            status=status,
            withdrawn_at=at or self.withdrawn_at or (utc_now_iso() if status == "withdrawn" else None),
            withdraw_reason=reason if reason is not None else self.withdraw_reason,
        )

    def to_dict(self, *, include_samples: bool = True) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "batch_id": self.batch_id,
            "owner_city_code": self.owner_city_code,
            "shared_city_codes": list(self.shared_city_codes),
            "all_city_codes": list(self.all_city_codes),
            "sample_count": len(self.samples),
            "sample_ids": list(self.sample_ids),
            "status": self.status,
            "created_at": self.created_at,
            "withdrawn_at": self.withdrawn_at,
            "withdraw_reason": self.withdraw_reason,
        }
        if include_samples:
            payload["samples"] = [sample.to_dict() for sample in self.samples]
        return payload


@dataclass(frozen=True)
class CityCalibration:
    """单个城市在某校准版本下实际服务的温度缩放工件与证据血缘。

    ``basis`` 取值：

    - ``city_independent_fit``：仅用本市自有独立样本拟合；
    - ``city_shared_fit``：拟合证据包含多城共用/借用批次；
    - ``recalibrated_after_withdrawal``：撤回后用剩余有效证据补做校准成功；
    - ``last_good_retained``：补做校准失败，沿用此前仍有效的原校准结果；
    - ``legacy_baseline`` / ``version_baseline`` / ``config_default``：无有效
      城市证据，回退到旧版/版本/配置全局基线温度。
    """

    city_code: str
    version_id: str
    temperature: float
    min_confidence_to_pass: float = 0.55
    basis: str = "config_default"
    generation: int = 1
    scope_revision: int = 0
    sample_count: int = 0
    positive_count: int = 0
    evidence_sample_ids: tuple[str, ...] = field(default_factory=tuple)
    evidence_batch_ids: tuple[str, ...] = field(default_factory=tuple)
    evidence_city_codes: tuple[str, ...] = field(default_factory=tuple)
    fitted_at: str | None = None
    serving_status: str = "serving"  # serving | retained_last_good | baseline_rollback
    recalibration_error: str | None = None

    def with_revision(self, revision: int) -> "CityCalibration":
        return replace(self, scope_revision=revision)

    def to_dict(self) -> dict[str, Any]:
        return {
            "city_code": self.city_code,
            "version_id": self.version_id,
            "temperature": round(float(self.temperature), 6),
            "min_confidence_to_pass": round(float(self.min_confidence_to_pass), 6),
            "basis": self.basis,
            "generation": int(self.generation),
            "scope_revision": int(self.scope_revision),
            "sample_count": int(self.sample_count),
            "positive_count": int(self.positive_count),
            "evidence_sample_ids": list(self.evidence_sample_ids),
            "evidence_batch_ids": list(self.evidence_batch_ids),
            "evidence_city_codes": list(self.evidence_city_codes),
            "fitted_at": self.fitted_at,
            "serving_status": self.serving_status,
            "recalibration_error": self.recalibration_error,
        }


@dataclass(frozen=True)
class CalibrationVersionManifest:
    """不可变校准版本清单（换版的版本载体）。"""

    version_id: str
    parent_version_id: str | None
    status: str  # draft | active | superseded
    baseline_temperature: float
    baseline_min_confidence: float
    city_calibrations: tuple[CityCalibration, ...] = field(default_factory=tuple)
    created_at: str = field(default_factory=utc_now_iso)
    activated_at: str | None = None
    note: str = ""

    def calibration_for(self, city_code: str) -> CityCalibration | None:
        for calibration in self.city_calibrations:
            if calibration.city_code == city_code:
                return calibration
        return None

    def with_status(self, status: str, *, activated_at: str | None = None) -> "CalibrationVersionManifest":
        return replace(
            self,
            status=status,
            activated_at=activated_at if activated_at is not None else self.activated_at,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "version_id": self.version_id,
            "parent_version_id": self.parent_version_id,
            "status": self.status,
            "baseline_temperature": round(float(self.baseline_temperature), 6),
            "baseline_min_confidence": round(float(self.baseline_min_confidence), 6),
            "created_at": self.created_at,
            "activated_at": self.activated_at,
            "note": self.note,
            "city_calibrations": [item.to_dict() for item in self.city_calibrations],
        }


@dataclass(frozen=True)
class RollbackScopeDecision:
    """服务对单个城市的回退范围判定与处置结果。"""

    city_code: str
    role: str = "unaffected"  # sample_owner | borrower | owner_and_borrower | unaffected
    affected: bool = False
    affected_batch_ids: tuple[str, ...] = field(default_factory=tuple)
    withdrawn_sample_ids_used: tuple[str, ...] = field(default_factory=tuple)
    active_evidence_sample_count: int = 0
    independent_sample_count: int = 0
    independent_evidence_valid: bool = False
    disposition: str = "unchanged"  # unchanged | recalibrate | rollback_baseline
    reason: str = ""
    previous_calibration: CityCalibration | None = None
    resolved_calibration: CityCalibration | None = None
    recalibration_succeeded: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "city_code": self.city_code,
            "role": self.role,
            "affected": self.affected,
            "affected_batch_ids": list(self.affected_batch_ids),
            "withdrawn_sample_ids_used": list(self.withdrawn_sample_ids_used),
            "active_evidence_sample_count": int(self.active_evidence_sample_count),
            "independent_sample_count": int(self.independent_sample_count),
            "independent_evidence_valid": bool(self.independent_evidence_valid),
            "disposition": self.disposition,
            "reason": self.reason,
            "recalibration_succeeded": self.recalibration_succeeded,
            "previous_calibration": self.previous_calibration.to_dict() if self.previous_calibration else None,
            "resolved_calibration": self.resolved_calibration.to_dict() if self.resolved_calibration else None,
        }


@dataclass(frozen=True)
class RollbackScopePlan:
    """一次撤回触发的回退范围判定计划（含逐城处置与执行结果）。"""

    plan_id: str
    scope_revision: int
    created_at: str
    withdrawn_batch_ids: tuple[str, ...] = field(default_factory=tuple)
    withdrawn_sample_ids: tuple[str, ...] = field(default_factory=tuple)
    reason: str = ""
    decisions: tuple[RollbackScopeDecision, ...] = field(default_factory=tuple)
    executed: bool = False

    @property
    def affected_cities(self) -> tuple[str, ...]:
        return tuple(d.city_code for d in self.decisions if d.affected)

    @property
    def recalibrate_cities(self) -> tuple[str, ...]:
        return tuple(d.city_code for d in self.decisions if d.disposition == "recalibrate")

    @property
    def rollback_cities(self) -> tuple[str, ...]:
        return tuple(d.city_code for d in self.decisions if d.disposition == "rollback_baseline")

    @property
    def retained_last_good_cities(self) -> tuple[str, ...]:
        return tuple(
            d.city_code
            for d in self.decisions
            if d.recalibration_succeeded is False and d.resolved_calibration is not None
            and d.resolved_calibration.serving_status == "retained_last_good"
        )

    def summary(self) -> dict[str, int]:
        return {
            "decision_cities": len(self.decisions),
            "affected_cities": len(self.affected_cities),
            "recalibrate_cities": len(self.recalibrate_cities),
            "rollback_baseline_cities": len(self.rollback_cities),
            "retained_last_good_cities": len(self.retained_last_good_cities),
        }

    def decision_for(self, city_code: str) -> RollbackScopeDecision | None:
        for decision in self.decisions:
            if decision.city_code == city_code:
                return decision
        return None

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "scope_revision": int(self.scope_revision),
            "created_at": self.created_at,
            "withdrawn_batch_ids": list(self.withdrawn_batch_ids),
            "withdrawn_sample_ids": list(self.withdrawn_sample_ids),
            "reason": self.reason,
            "executed": bool(self.executed),
            "summary": self.summary(),
            "affected_cities": list(self.affected_cities),
            "recalibrate_cities": list(self.recalibrate_cities),
            "rollback_cities": list(self.rollback_cities),
            "retained_last_good_cities": list(self.retained_last_good_cities),
            "decisions": [item.to_dict() for item in self.decisions],
        }


@dataclass(frozen=True)
class CalibrationSnapshot:
    """一次推荐请求钉住的不可变校准版本快照。

    推荐全程（房型评估、排序、审计台账）只允许使用这一个快照，从而保证并发
    换版时「房型去留」与「台账」对应同一校准版。
    """

    snapshot_id: str
    version_id: str
    scope_revision: int
    captured_at: str
    baseline_temperature: float
    baseline_min_confidence: float
    city_calibrations: tuple[CityCalibration, ...] = field(default_factory=tuple)
    rollback_plan_id: str | None = None

    def calibration_for(self, city_code: str) -> CityCalibration:
        for calibration in self.city_calibrations:
            if calibration.city_code == city_code:
                return calibration
        return CityCalibration(
            city_code=city_code,
            version_id=self.version_id,
            temperature=float(self.baseline_temperature),
            min_confidence_to_pass=float(self.baseline_min_confidence),
            basis="version_baseline",
            scope_revision=int(self.scope_revision),
            fitted_at=self.captured_at,
            serving_status="baseline_rollback",
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot_id": self.snapshot_id,
            "calibration_version_id": self.version_id,
            "scope_revision": int(self.scope_revision),
            "captured_at": self.captured_at,
            "baseline_temperature": round(float(self.baseline_temperature), 6),
            "baseline_min_confidence_to_pass": round(float(self.baseline_min_confidence), 6),
            "rollback_plan_id": self.rollback_plan_id,
            "city_calibrations": [item.to_dict() for item in self.city_calibrations],
        }


@dataclass(frozen=True)
class CityRecalibrationResult:
    """单个城市补做校准的结果（失败时保留原校准工件）。"""

    city_code: str
    succeeded: bool
    calibration: CityCalibration
    retained_previous: bool = False
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "city_code": self.city_code,
            "succeeded": bool(self.succeeded),
            "retained_previous": bool(self.retained_previous),
            "error": self.error,
            "calibration": self.calibration.to_dict(),
        }


class CalibrationRecalibrationError(RuntimeError):
    """补做校准失败（拟合服务异常或被运维注入的失败）。"""
