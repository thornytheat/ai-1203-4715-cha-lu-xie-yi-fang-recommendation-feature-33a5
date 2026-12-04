"""合规校准换版与撤回回退范围判定服务。

核心语义（对应协议房推荐的合规校准换版要求）：

1. 校准样本按批次登记，批次带「样本所在城市」与「多城共用/借用城市」血缘；
   撤回的样本进入永久排除集，任何新的温度拟合都不得再使用。
2. 校准按版本（:class:`CalibrationVersionManifest`）管理，版本可切换；
   每次推荐通过 :meth:`pin_snapshot` 钉住一个不可变快照，评估与审计台账
   共用同一快照，换版并发不会造成房型去留与台账错版。
3. 撤回触发 :meth:`plan_rollback_scope`：以「城市当前生效校准的证据血缘是否
   命中被撤回样本」为唯一 affected 判据，逐城判定回退范围——
   - 仍有本市独立有效证据：``recalibrate``（用剩余有效证据补做校准，不整版
     退回旧版，避免有独立依据的城市重新漏订可订房）；
   - 无独立有效证据（典型为只借用过共用批次的城市）：``rollback_baseline``
     （回退到旧版全局基线，不再用失去依据的分数放行）；
   - 血缘未命中：``unchanged``。
4. 补做校准逐城隔离失败：失败城市继续沿用此前的校准结果（last-good），
   推荐恢复后该城决策与原校准一致；成功后血缘只含未撤回样本。
"""

from __future__ import annotations

from dataclasses import replace
import hashlib
from threading import RLock
from typing import Any, Callable, NamedTuple, Sequence

from .contracts import (
    CalibrationRecalibrationError,
    CalibrationSample,
    CalibrationSampleBatch,
    CalibrationSnapshot,
    CalibrationVersionManifest,
    CityCalibration,
    CityRecalibrationResult,
    RollbackScopeDecision,
    RollbackScopePlan,
    utc_now_iso,
)

RecalibratorHook = Callable[[str, Sequence[CalibrationSample]], float]


class _ScopeSets(NamedTuple):
    """Resolved withdrawal scope: blocked sample ids, affected batch id set, and requested tuples."""

    blocked_sample_ids: set[str]
    scope_batch_ids: set[str]
    candidate_batch_ids: tuple[str, ...]
    candidate_sample_ids: tuple[str, ...]


class CalibrationVersionService:
    """Thread-safe calibration version registry, withdrawal lineage, and scoped rollback."""

    def __init__(
        self,
        calibration_config: dict[str, Any] | None = None,
        versioning_config: dict[str, Any] | None = None,
        *,
        recalibrator: RecalibratorHook | None = None,
    ) -> None:
        cal_cfg = calibration_config or {}
        ver_cfg = versioning_config or {}

        self._baseline_temperature = max(0.05, float(cal_cfg.get("temperature", 1.65)))
        self._baseline_min_confidence = float(cal_cfg.get("min_confidence_to_pass", 0.55))

        self._default_version_id = str(
            ver_cfg.get("default_version_id")
            or cal_cfg.get("calibration_version_id")
            or "calib-v1-global"
        )
        self._min_independent_samples = max(1, int(ver_cfg.get("min_independent_samples", 2)))
        self._min_fit_samples = max(1, int(ver_cfg.get("min_fit_samples", 2)))
        self._require_label_balance = bool(ver_cfg.get("require_label_balance", True))
        self._rollback_borrowed_without_independent = bool(
            ver_cfg.get("rollback_borrowed_without_independent", True)
        )
        self._legacy_temperature = float(
            ver_cfg.get("legacy_baseline_temperature", self._baseline_temperature)
        )
        self._legacy_min_confidence = float(
            ver_cfg.get("legacy_min_confidence_to_pass", self._baseline_min_confidence)
        )
        self._failure_message = str(
            ver_cfg.get("recalibration_failure_message", "校准补做失败：拟合服务暂不可用")
        )

        self._lock = RLock()
        self._recalibrator = recalibrator

        self._batches: dict[str, CalibrationSampleBatch] = {}
        self._samples: dict[str, CalibrationSample] = {}
        self._withdrawn_sample_ids: set[str] = set()

        self._versions: dict[str, CalibrationVersionManifest] = {}
        self._active_version_id: str = self._default_version_id
        self._active_city_calibrations: dict[str, CityCalibration] = {}
        self._last_good_city_calibrations: dict[str, CityCalibration] = {}

        self._plans: dict[str, RollbackScopePlan] = {}
        self._scope_revision = 0
        self._snapshot_seq = 0
        self._plan_seq = 0
        self._event_log: list[dict[str, Any]] = []
        self._forced_failures: dict[str, int] = {}

        self._ensure_default_version()

    # ------------------------------------------------------------------ properties

    @property
    def active_version_id(self) -> str:
        with self._lock:
            return self._active_version_id

    @property
    def scope_revision(self) -> int:
        with self._lock:
            return self._scope_revision

    @property
    def min_independent_samples(self) -> int:
        return self._min_independent_samples

    # ------------------------------------------------------------------ internal helpers

    def _log_event(self, event_type: str, **payload: Any) -> None:
        self._event_log.append(
            {"event_type": event_type, "recorded_at": utc_now_iso(), **payload}
        )

    def _ensure_default_version(self) -> None:
        if self._default_version_id not in self._versions:
            manifest = CalibrationVersionManifest(
                version_id=self._default_version_id,
                parent_version_id=None,
                status="active",
                baseline_temperature=self._baseline_temperature,
                baseline_min_confidence=self._baseline_min_confidence,
                city_calibrations=(),
                created_at=utc_now_iso(),
                activated_at=utc_now_iso(),
                note="配置默认全局校准（旧版基线）",
            )
            self._versions[self._default_version_id] = manifest
            self._active_version_id = self._default_version_id

    def _grid_fit_temperature(self, samples: Sequence[CalibrationSample]) -> float:
        """Fit scalar temperature with the same grid/NLL semantics as M5 evaluator."""
        if not samples:
            return self._baseline_temperature
        logits = [float(sample.logit) for sample in samples]
        labels = [int(sample.label) for sample in samples]
        # Lazy import keeps the versioning package independently importable and avoids cycles.
        from hotel_corporate_features.compliance_score_eval.service import (
            ComplianceScoreEvalService,
        )

        fitter = ComplianceScoreEvalService(
            {
                "temperature": self._baseline_temperature,
                "ood_mahalanobis_threshold": 3.8,
                "ood_energy_threshold": 2.4,
                "min_confidence_to_pass": self._baseline_min_confidence,
            }
        )
        return fitter.fit_temperature(logits, labels)

    def _fit_city_temperature(
        self,
        city_code: str,
        samples: Sequence[CalibrationSample],
    ) -> float:
        """Fit one city, honoring operations-injected recalibration failures and custom hooks."""
        remaining = self._forced_failures.get(city_code, 0)
        if remaining > 0:
            self._forced_failures[city_code] = remaining - 1
            raise CalibrationRecalibrationError(
                f"{self._failure_message}（city={city_code}, remaining_injected={remaining - 1}）"
            )
        if self._recalibrator is not None:
            return max(0.05, float(self._recalibrator(city_code, tuple(samples))))
        return self._grid_fit_temperature(samples)

    def _evidence_valid(self, samples: Sequence[CalibrationSample]) -> bool:
        if len(samples) < self._min_fit_samples:
            return False
        if self._require_label_balance and len({int(sample.label) > 0 for sample in samples}) < 2:
            return False
        return True

    def _independent_evidence_valid(self, own_samples: Sequence[CalibrationSample]) -> bool:
        return (
            len(own_samples) >= self._min_independent_samples
            and self._evidence_valid(own_samples)
        )

    def _city_evidence(
        self,
        city_code: str,
        *,
        withdrawn: set[str] | None = None,
    ) -> tuple[list[CalibrationSample], list[CalibrationSample], tuple[str, ...]]:
        """Return (own independent samples, borrowed shared samples, contributing batch ids).

        Withdrawn sample ids are always excluded, so recalled samples can never
        participate in a calibration fit.
        """
        blocked = self._withdrawn_sample_ids if withdrawn is None else withdrawn
        own: list[CalibrationSample] = []
        borrowed: list[CalibrationSample] = []
        batch_ids: set[str] = set()
        for sample in self._samples.values():
            if sample.sample_id in blocked:
                continue
            batch = self._batches.get(sample.batch_id)
            if sample.owner_city_code == city_code:
                own.append(sample)
                batch_ids.add(sample.batch_id)
            elif batch is not None and city_code in batch.shared_city_codes:
                borrowed.append(sample)
                batch_ids.add(sample.batch_id)
        return own, borrowed, tuple(sorted(batch_ids))

    def _baseline_calibration(
        self,
        city_code: str,
        *,
        version_id: str | None = None,
        reason_basis: str = "legacy_baseline",
        revision: int | None = None,
        at: str | None = None,
    ) -> CityCalibration:
        """Resolve the legacy/old-version global baseline artifact for a city."""
        temperature = self._legacy_temperature
        min_confidence = self._legacy_min_confidence
        resolved_version = version_id or self._active_version_id
        parent = self._versions.get(self._active_version_id)
        if parent is not None and parent.parent_version_id:
            legacy = self._versions.get(parent.parent_version_id)
            if legacy is not None:
                temperature = legacy.baseline_temperature
                min_confidence = legacy.baseline_min_confidence
                resolved_version = legacy.version_id
        return CityCalibration(
            city_code=city_code,
            version_id=resolved_version,
            temperature=round(float(temperature), 4),
            min_confidence_to_pass=float(min_confidence),
            basis=reason_basis,
            generation=1,
            scope_revision=self._scope_revision if revision is None else revision,
            fitted_at=at or utc_now_iso(),
            serving_status="baseline_rollback",
        )

    def _make_city_calibration(
        self,
        city_code: str,
        samples: Sequence[CalibrationSample],
        batch_ids: Sequence[str],
        *,
        version_id: str,
        basis: str,
        generation: int,
        at: str,
    ) -> CityCalibration:
        temperature = self._grid_fit_temperature(samples)
        evidence_cities = sorted(
            {sample.owner_city_code for sample in samples if sample.owner_city_code}
        )
        return CityCalibration(
            city_code=city_code,
            version_id=version_id,
            temperature=round(float(temperature), 4),
            min_confidence_to_pass=self._baseline_min_confidence,
            basis=basis,
            generation=generation,
            scope_revision=self._scope_revision,
            sample_count=len(samples),
            positive_count=sum(1 for sample in samples if int(sample.label) > 0),
            evidence_sample_ids=tuple(sample.sample_id for sample in samples),
            evidence_batch_ids=tuple(batch_ids),
            evidence_city_codes=tuple(evidence_cities),
            fitted_at=at,
            serving_status="serving",
        )

    # ------------------------------------------------------------------ sample ingestion

    def register_batch(self, batch: CalibrationSampleBatch | dict[str, Any]) -> CalibrationSampleBatch:
        """Register one calibration sample batch (validates ids and attaches lineage)."""
        parsed = CalibrationSampleBatch.from_dict(batch) if isinstance(batch, dict) else batch
        if not parsed.batch_id:
            raise ValueError("Calibration sample batch requires a non-empty batch_id")
        if not parsed.owner_city_code:
            raise ValueError(f"Calibration batch {parsed.batch_id} requires owner_city_code")
        if not parsed.samples:
            raise ValueError(f"Calibration batch {parsed.batch_id} must contain at least one sample")
        with self._lock:
            if parsed.batch_id in self._batches:
                raise ValueError(f"Calibration batch already registered: {parsed.batch_id}")
            for sample in parsed.samples:
                if not sample.sample_id:
                    raise ValueError(
                        f"Calibration batch {parsed.batch_id} contains a sample without sample_id"
                    )
                if sample.sample_id in self._samples:
                    raise ValueError(f"Duplicate calibration sample_id: {sample.sample_id}")
            stored = CalibrationSampleBatch(
                batch_id=parsed.batch_id,
                owner_city_code=parsed.owner_city_code,
                samples=tuple(
                    CalibrationSample(
                        sample_id=sample.sample_id,
                        logit=sample.logit,
                        label=sample.label,
                        batch_id=parsed.batch_id,
                        owner_city_code=parsed.owner_city_code,
                        note=sample.note,
                    )
                    for sample in parsed.samples
                ),
                shared_city_codes=tuple(dict.fromkeys(parsed.shared_city_codes)),
                status=parsed.status,
                created_at=parsed.created_at or utc_now_iso(),
                withdrawn_at=parsed.withdrawn_at,
                withdraw_reason=parsed.withdraw_reason,
            )
            self._batches[stored.batch_id] = stored
            for sample in stored.samples:
                self._samples[sample.sample_id] = sample
            self._log_event(
                "calibration_batch_registered",
                batch_id=stored.batch_id,
                owner_city_code=stored.owner_city_code,
                shared_city_codes=list(stored.shared_city_codes),
                sample_count=len(stored.samples),
            )
            return stored

    def ingest_calibration_samples(
        self,
        payload: dict[str, Any] | Sequence[CalibrationSampleBatch | dict[str, Any]],
    ) -> list[CalibrationSampleBatch]:
        """Ingest batches from an API/scenario payload.

        Accepted shapes:

        * ``{"batches": [batch, ...]}``;
        * a single batch dict (``batch_id``/``owner_city_code``/``samples``);
        * ``{"owner_city_code": ..., "samples": [...], "shared_city_codes": [...]}``
          (synthesizes a batch id);
        * a sequence of batch objects/dicts.
        """
        if isinstance(payload, Sequence) and not isinstance(payload, (str, bytes, dict)):
            return [self.register_batch(item) for item in payload]  # type: ignore[arg-type]
        if not isinstance(payload, dict):
            raise ValueError("calibration payload must be an object or a list of batches")
        if isinstance(payload.get("batches"), list):
            return [self.register_batch(item) for item in payload["batches"]]
        if "samples" in payload and ("owner_city_code" in payload or "city_code" in payload):
            synthesized = dict(payload)
            synthesized.setdefault(
                "batch_id",
                f"BATCH-{payload.get('owner_city_code') or payload.get('city_code')}-"
                f"{hashlib.sha1(str(payload.get('samples')).encode('utf-8')).hexdigest()[:8]}",
            )
            return [self.register_batch(synthesized)]
        if "batch_id" in payload or "id" in payload:
            return [self.register_batch(payload)]
        raise ValueError(
            "Unrecognized calibration payload: provide 'batches' or a batch with samples"
        )

    # ------------------------------------------------------------------ version switching

    def register_baseline_version(
        self,
        version_id: str,
        *,
        parent_version_id: str | None = None,
        baseline_temperature: float | None = None,
        baseline_min_confidence: float | None = None,
        note: str = "",
        activate: bool=False,
    ) -> CalibrationVersionManifest:
        """Register (or replace) a baseline/legacy version manifest without city fits."""
        with self._lock:
            manifest = CalibrationVersionManifest(
                version_id=version_id,
                parent_version_id=parent_version_id,
                status="active" if activate else "draft",
                baseline_temperature=(
                    self._baseline_temperature if baseline_temperature is None else float(baseline_temperature)
                ),
                baseline_min_confidence=(
                    self._baseline_min_confidence
                    if baseline_min_confidence is None
                    else float(baseline_min_confidence)
                ),
                city_calibrations=(),
                created_at=utc_now_iso(),
                activated_at=utc_now_iso() if activate else None,
                note=note,
            )
            self._versions[version_id] = manifest
            self._log_event("calibration_version_registered", version_id=version_id, activate=activate)
            if activate:
                self._activate_locked(version_id)
            return manifest

    def build_version(
        self,
        version_id: str,
        *,
        parent_version_id: str | None = None,
        activate: bool = False,
        note: str = "",
    ) -> CalibrationVersionManifest:
        """Build a new calibration version by fitting every known city on ACTIVE samples.

        Withdrawn samples are excluded; cities without enough valid evidence receive
        the version baseline artifact.
        """
        if not version_id:
            raise ValueError("version_id is required")
        with self._lock:
            if version_id in self._versions:
                raise ValueError(f"Calibration version already exists: {version_id}")
            at = utc_now_iso()
            city_ids = sorted(
                {sample.owner_city_code for sample in self._samples.values()}
                | {city for batch in self._batches.values() for city in batch.all_city_codes}
            )
            city_calibrations: list[CityCalibration] = []
            for city_code in city_ids:
                own, borrowed, batch_ids = self._city_evidence(city_code)
                pool = own + borrowed
                if self._evidence_valid(pool):
                    basis = "city_shared_fit" if borrowed else "city_independent_fit"
                    city_calibrations.append(
                        self._make_city_calibration(
                            city_code,
                            pool,
                            batch_ids,
                            version_id=version_id,
                            basis=basis,
                            generation=1,
                            at=at,
                        )
                    )
                else:
                    city_calibrations.append(
                        CityCalibration(
                            city_code=city_code,
                            version_id=version_id,
                            temperature=self._baseline_temperature,
                            min_confidence_to_pass=self._baseline_min_confidence,
                            basis="version_baseline",
                            generation=1,
                            scope_revision=self._scope_revision,
                            fitted_at=at,
                            serving_status="baseline_rollback",
                        )
                    )
            manifest = CalibrationVersionManifest(
                version_id=version_id,
                parent_version_id=parent_version_id or self._default_version_id,
                status="draft",
                baseline_temperature=self._baseline_temperature,
                baseline_min_confidence=self._baseline_min_confidence,
                city_calibrations=tuple(city_calibrations),
                created_at=at,
                note=note,
            )
            self._versions[version_id] = manifest
            self._log_event(
                "calibration_version_built",
                version_id=version_id,
                parent_version_id=manifest.parent_version_id,
                city_count=len(city_calibrations),
            )
            if activate:
                self._activate_locked(version_id)
            return manifest

    def _activate_locked(self, version_id: str) -> CalibrationVersionManifest:
        manifest = self._versions.get(version_id)
        if manifest is None:
            raise KeyError(f"Unknown calibration version: {version_id}")
        previous_id = self._active_version_id
        if previous_id and previous_id in self._versions and previous_id != version_id:
            previous = self._versions[previous_id]
            self._versions[previous_id] = previous.with_status("superseded")
        activated = manifest.with_status("active", activated_at=utc_now_iso())
        self._versions[version_id] = activated
        self._active_version_id = version_id
        self._active_city_calibrations = {
            calibration.city_code: calibration for calibration in activated.city_calibrations
        }
        for calibration in activated.city_calibrations:
            if calibration.basis in {"city_independent_fit", "city_shared_fit"}:
                self._last_good_city_calibrations[calibration.city_code] = calibration
        self._log_event(
            "calibration_version_activated",
            version_id=version_id,
            previous_version_id=previous_id,
        )
        return activated

    def activate_version(self, version_id: str) -> CalibrationVersionManifest:
        """Switch the active calibration version (换版) atomically."""
        with self._lock:
            return self._activate_locked(version_id)

    # Alias used by pipeline/HTTP ergonomics.
    switch_calibration_version = activate_version
    switch_version = activate_version

    # ------------------------------------------------------------------ snapshots

    def pin_snapshot(self, *, request_id: str | None = None) -> CalibrationSnapshot:
        """Pin an immutable, internally consistent calibration snapshot for one recommendation."""
        with self._lock:
            self._snapshot_seq += 1
            captured_at = utc_now_iso()
            active = self._versions.get(self._active_version_id)
            baseline_temperature = (
                active.baseline_temperature if active is not None else self._baseline_temperature
            )
            baseline_min_confidence = (
                active.baseline_min_confidence
                if active is not None
                else self._baseline_min_confidence
            )
            latest_plan_id = next(reversed(self._plans)) if self._plans else None
            request_part = request_id or "anonymous"
            digest_material = f"{request_part}:{captured_at}:{self._snapshot_seq}"
            snapshot_id = (
                f"CAL-SNAP-{self._scope_revision:04d}-{self._snapshot_seq:06d}"
                f"-{hashlib.sha1(digest_material.encode('utf-8')).hexdigest()[:8]}"
            )
            return CalibrationSnapshot(
                snapshot_id=snapshot_id,
                version_id=self._active_version_id,
                scope_revision=self._scope_revision,
                captured_at=captured_at,
                baseline_temperature=baseline_temperature,
                baseline_min_confidence=baseline_min_confidence,
                city_calibrations=tuple(self._active_city_calibrations.values()),
                rollback_plan_id=latest_plan_id,
            )

    snapshot = pin_snapshot

    def get_snapshot(self) -> CalibrationSnapshot:
        return self.pin_snapshot()

    # ------------------------------------------------------------------ withdrawal + scope planning

    def _resolve_scope_sets(
        self,
        *,
        batch_ids: Sequence[str] | None,
        sample_ids: Sequence[str] | None,
    ) -> _ScopeSets:
        candidate_batch_ids = set(batch_ids or ())
        candidate_sample_ids = set(sample_ids or ())
        for batch_id in candidate_batch_ids:
            batch = self._batches.get(batch_id)
            if batch is None:
                raise KeyError(f"Unknown calibration sample batch: {batch_id}")
            candidate_sample_ids.update(batch.sample_ids)
        unknown_samples = [sid for sid in candidate_sample_ids if sid not in self._samples]
        if unknown_samples:
            raise KeyError(f"Unknown calibration sample ids: {sorted(unknown_samples)[:5]}")
        blocked = set(self._withdrawn_sample_ids) | candidate_sample_ids
        scope_batch_ids = {
            sample.batch_id for sample in self._samples.values() if sample.sample_id in blocked
        }
        return _ScopeSets(
            blocked_sample_ids=blocked,
            scope_batch_ids=scope_batch_ids,
            candidate_batch_ids=tuple(sorted(candidate_batch_ids)),
            candidate_sample_ids=tuple(sorted(candidate_sample_ids)),
        )

    def _build_plan_locked(
        self,
        *,
        withdrawn_batch_ids: Sequence[str],
        withdrawn_sample_ids: Sequence[str],
        reason: str,
        blocked: set[str] | None = None,
    ) -> RollbackScopePlan:
        blocked_set = set(self._withdrawn_sample_ids) if blocked is None else set(blocked)
        scope_batch_ids = {
            sample.batch_id for sample in self._samples.values() if sample.sample_id in blocked_set
        }
        decisions: list[RollbackScopeDecision] = []
        for city_code, current in sorted(self._active_city_calibrations.items()):
            used_withdrawn = tuple(
                sid for sid in current.evidence_sample_ids if sid in blocked_set
            )
            affected_batches = tuple(
                bid for bid in current.evidence_batch_ids if bid in scope_batch_ids
            )
            affected = bool(used_withdrawn or affected_batches)
            if not affected:
                decisions.append(
                    RollbackScopeDecision(
                        city_code=city_code,
                        role="unaffected",
                        affected=False,
                        disposition="unchanged",
                        reason="当前生效校准的证据血缘未命中撤回样本，保持原校准",
                        previous_calibration=current,
                        resolved_calibration=current,
                        recalibration_succeeded=None,
                    )
                )
                continue

            roles: list[str] = []
            for batch_id in affected_batches:
                batch = self._batches.get(batch_id)
                if batch is None:
                    continue
                if batch.owner_city_code == city_code:
                    roles.append("sample_owner")
                if city_code in batch.shared_city_codes:
                    roles.append("borrower")
            if "sample_owner" in roles and "borrower" in roles:
                role = "owner_and_borrower"
            elif roles:
                role = roles[0]
            else:
                role = "affected_evidence"

            own, pooled_borrowed, _ = self._city_evidence(city_code, withdrawn=blocked_set)
            surviving_pool = own + pooled_borrowed
            independent_valid = self._independent_evidence_valid(own)
            surviving_valid = self._evidence_valid(surviving_pool)

            if independent_valid:
                disposition = "recalibrate"
                reason_text = (
                    f"命中撤回批次 {list(affected_batches)}；本市仍有 {len(own)} 条独立有效样本，"
                    "按剩余证据补做城市校准，不整版退回旧版"
                )
            elif self._rollback_borrowed_without_independent and not independent_valid:
                disposition = "rollback_baseline"
                reason_text = (
                    f"命中撤回批次 {list(affected_batches)}；本市独立有效样本不足"
                    f"（{len(own)}/{self._min_independent_samples}），"
                    "其校准曾借用撤回的多城共用样本，须范围化回退旧版全局基线，"
                    "不得继续使用失去依据的分数放行"
                )
            elif surviving_valid:
                disposition = "recalibrate"
                reason_text = "撤回后仍有未撤回证据，按剩余证据补做校准"
            else:
                disposition = "rollback_baseline"
                reason_text = "撤回后无有效校准证据，回退旧版全局基线"

            decisions.append(
                RollbackScopeDecision(
                    city_code=city_code,
                    role=role,
                    affected=True,
                    affected_batch_ids=tuple(sorted(set(affected_batches))),
                    withdrawn_sample_ids_used=used_withdrawn,
                    active_evidence_sample_count=len(surviving_pool),
                    independent_sample_count=len(own),
                    independent_evidence_valid=independent_valid,
                    disposition=disposition,
                    reason=reason_text,
                    previous_calibration=current,
                    resolved_calibration=None,
                    recalibration_succeeded=None,
                )
            )

        self._plan_seq += 1
        plan_id = f"ROLLBACK-PLAN-{self._plan_seq:06d}-{hashlib.sha1((','.join(withdrawn_sample_ids) or 'none').encode()).hexdigest()[:8]}"
        return RollbackScopePlan(
            plan_id=plan_id,
            scope_revision=self._scope_revision + 1,
            created_at=utc_now_iso(),
            withdrawn_batch_ids=tuple(withdrawn_batch_ids),
            withdrawn_sample_ids=tuple(withdrawn_sample_ids),
            reason=reason,
            decisions=tuple(decisions),
            executed=False,
        )

    def plan_rollback_scope(
        self,
        *,
        batch_ids: Sequence[str] | None = None,
        sample_ids: Sequence[str] | None = None,
        reason: str = "dry-run rollback scope assessment",
    ) -> RollbackScopePlan:
        """Compute the per-city rollback scope WITHOUT mutating state (dry run)."""
        with self._lock:
            scope = self._resolve_scope_sets(batch_ids=batch_ids, sample_ids=sample_ids)
            return self._build_plan_locked(
                withdrawn_batch_ids=scope.candidate_batch_ids or tuple(sorted(scope.scope_batch_ids)),
                withdrawn_sample_ids=scope.candidate_sample_ids,
                reason=reason,
                blocked=scope.blocked_sample_ids,
            )

    # Descriptive aliases for the "service judges the rollback scope" entry point.
    determine_rollback_scope = plan_rollback_scope
    judge_rollback_scope = plan_rollback_scope

    def apply_rollback_plan(self, plan: RollbackScopePlan) -> RollbackScopePlan:
        """Execute a previously planned (dry-run) scope decision and persist it.

        If the plan came from a dry run, its candidate withdrawal is recorded first so
        that execution-time refits exclude the recalled samples exactly like the
        direct ``withdraw_*`` path.
        """
        with self._lock:
            if plan.executed:
                return plan
            at = utc_now_iso()
            for sample_id in plan.withdrawn_sample_ids:
                self._withdrawn_sample_ids.add(sample_id)
            for batch_id in plan.withdrawn_batch_ids:
                batch = self._batches.get(batch_id)
                if batch is None or batch.status != "active":
                    continue
                remaining_active = [
                    sample for sample in batch.samples if sample.sample_id not in self._withdrawn_sample_ids
                ]
                status = "withdrawn" if not remaining_active else "partially_withdrawn"
                self._batches[batch_id] = batch.with_status(status, reason=plan.reason, at=at)
            if plan.scope_revision > self._scope_revision:
                self._scope_revision = plan.scope_revision
            executed = self._execute_plan_locked(plan)
            self._plans[executed.plan_id] = executed
            self._log_event(
                "calibration_rollback_plan_applied",
                plan_id=executed.plan_id,
                scope_revision=executed.scope_revision,
                summary=executed.summary(),
            )
            return executed

    def withdraw_samples(
        self,
        request: Sequence[str] | dict[str, Any],
        *,
        reason: str = "校准样本撤回",
        apply: bool = True,
    ) -> RollbackScopePlan:
        """Flexible withdrawal entry: sample-id list or ``{"batch_ids": [...], "sample_ids": [...]}``."""
        if isinstance(request, dict):
            batch_ids = request.get("batch_ids") or []
            sample_ids = request.get("sample_ids") or []
            if batch_ids:
                return self.withdraw_batches(list(batch_ids), reason=reason, apply=apply)
            return self.withdraw_sample_ids(list(sample_ids), reason=reason, apply=apply)
        return self.withdraw_sample_ids(list(request), reason=reason, apply=apply)

    def withdraw_batches(
        self,
        batch_ids: Sequence[str],
        *,
        reason: str = "多城共用校准样本撤回",
        apply: bool = True,
    ) -> RollbackScopePlan:
        """Withdraw whole batches, exclude their samples from calibration, judge and apply scope."""
        with self._lock:
            if not batch_ids:
                raise ValueError("batch_ids must not be empty")
            scope = self._resolve_scope_sets(batch_ids=list(batch_ids), sample_ids=None)
            at = utc_now_iso()
            for batch_id in batch_ids:
                batch = self._batches[batch_id]
                for sample in batch.samples:
                    self._withdrawn_sample_ids.add(sample.sample_id)
                self._batches[batch_id] = batch.with_status("withdrawn", reason=reason, at=at)
            self._scope_revision += 1
            plan = self._build_plan_locked(
                withdrawn_batch_ids=tuple(batch_ids),
                withdrawn_sample_ids=scope.candidate_sample_ids,
                reason=reason,
                blocked=scope.blocked_sample_ids,
            )
            plan = RollbackScopePlan(
                plan_id=plan.plan_id,
                scope_revision=self._scope_revision,
                created_at=plan.created_at,
                withdrawn_batch_ids=plan.withdrawn_batch_ids,
                withdrawn_sample_ids=plan.withdrawn_sample_ids,
                reason=plan.reason,
                decisions=plan.decisions,
                executed=False,
            )
            if apply:
                plan = self._execute_plan_locked(plan)
            self._plans[plan.plan_id] = plan
            self._log_event(
                "calibration_samples_withdrawn",
                batch_ids=list(batch_ids),
                sample_ids=list(scope.candidate_sample_ids),
                reason=reason,
                plan_id=plan.plan_id,
                scope_revision=self._scope_revision,
                summary=plan.summary(),
            )
            return plan

    def withdraw_sample_ids(
        self,
        sample_ids: Sequence[str],
        *,
        reason: str = "校准样本撤回",
        apply: bool = True,
    ) -> RollbackScopePlan:
        """Withdraw individual samples (and mark their batches partially/fully withdrawn)."""
        with self._lock:
            if not sample_ids:
                raise ValueError("sample_ids must not be empty")
            scope = self._resolve_scope_sets(batch_ids=None, sample_ids=list(sample_ids))
            at = utc_now_iso()
            for sample_id in sample_ids:
                self._withdrawn_sample_ids.add(sample_id)
            for batch_id in sorted(scope.scope_batch_ids):
                batch = self._batches[batch_id]
                remaining_active = [
                    sample for sample in batch.samples if sample.sample_id not in self._withdrawn_sample_ids
                ]
                status = "withdrawn" if not remaining_active else "partially_withdrawn"
                self._batches[batch_id] = batch.with_status(status, reason=reason, at=at)
            self._scope_revision += 1
            plan = self._build_plan_locked(
                withdrawn_batch_ids=tuple(sorted(scope.scope_batch_ids)),
                withdrawn_sample_ids=tuple(sample_ids),
                reason=reason,
                blocked=scope.blocked_sample_ids,
            )
            plan = RollbackScopePlan(
                plan_id=plan.plan_id,
                scope_revision=self._scope_revision,
                created_at=plan.created_at,
                withdrawn_batch_ids=plan.withdrawn_batch_ids,
                withdrawn_sample_ids=plan.withdrawn_sample_ids,
                reason=plan.reason,
                decisions=plan.decisions,
                executed=False,
            )
            if apply:
                plan = self._execute_plan_locked(plan)
            self._plans[plan.plan_id] = plan
            self._log_event(
                "calibration_samples_withdrawn",
                sample_ids=list(sample_ids),
                batch_ids=sorted(scope.scope_batch_ids),
                reason=reason,
                plan_id=plan.plan_id,
                scope_revision=self._scope_revision,
            )
            return plan

    # ------------------------------------------------------------------ execution + recalibration

    def _execute_plan_locked(self, plan: RollbackScopePlan) -> RollbackScopePlan:
        executed_decisions: list[RollbackScopeDecision] = []
        for decision in plan.decisions:
            if decision.disposition == "unchanged":
                executed_decisions.append(decision)
                continue

            if decision.disposition == "rollback_baseline":
                baseline = self._baseline_calibration(
                    decision.city_code,
                    version_id=self._active_version_id,
                    reason_basis="legacy_baseline",
                    revision=self._scope_revision,
                )
                self._active_city_calibrations[decision.city_code] = baseline
                executed_decisions.append(
                    replace(
                        decision,
                        resolved_calibration=baseline,
                        recalibration_succeeded=True,
                        reason=decision.reason + "；已范围化回退旧版全局基线",
                    )
                )
                continue

            # disposition == "recalibrate": 补做校准，逐城隔离失败。
            own, borrowed, batch_ids = self._city_evidence(decision.city_code)
            surviving = own + borrowed
            previous = decision.previous_calibration or self._last_good_city_calibrations.get(
                decision.city_code
            )
            try:
                temperature = self._fit_city_temperature(decision.city_code, surviving)
                at = utc_now_iso()
                new_calibration = CityCalibration(
                    city_code=decision.city_code,
                    version_id=self._active_version_id,
                    temperature=round(float(temperature), 4),
                    min_confidence_to_pass=(
                        previous.min_confidence_to_pass if previous is not None
                        else self._baseline_min_confidence
                    ),
                    basis="recalibrated_after_withdrawal",
                    generation=(previous.generation + 1 if previous is not None else 1),
                    scope_revision=self._scope_revision,
                    sample_count=len(surviving),
                    positive_count=sum(1 for sample in surviving if int(sample.label) > 0),
                    evidence_sample_ids=tuple(sample.sample_id for sample in surviving),
                    evidence_batch_ids=batch_ids,
                    evidence_city_codes=tuple(
                        sorted({sample.owner_city_code for sample in surviving if sample.owner_city_code})
                    ),
                    fitted_at=at,
                    serving_status="serving",
                )
                self._active_city_calibrations[decision.city_code] = new_calibration
                self._last_good_city_calibrations[decision.city_code] = new_calibration
                executed_decisions.append(
                    replace(
                        decision,
                        resolved_calibration=new_calibration,
                        recalibration_succeeded=True,
                        reason=decision.reason + "；补做校准成功，新证据血缘已排除撤回样本",
                    )
                )
            except Exception as exc:  # 补做校准逐城隔离：任何失败都保留原校准
                retained_source = previous or self._active_city_calibrations.get(decision.city_code)
                if retained_source is None:
                    # 理论上不会发生：被判定 recalibrate 的城市一定有原校准。
                    baseline = self._baseline_calibration(
                        decision.city_code,
                        version_id=self._active_version_id,
                        reason_basis="legacy_baseline",
                        revision=self._scope_revision,
                    )
                    self._active_city_calibrations[decision.city_code] = baseline
                    executed_decisions.append(
                        replace(
                            decision,
                            resolved_calibration=baseline,
                            recalibration_succeeded=False,
                            reason=decision.reason + f"；补做校准失败且无原结果可沿用：{exc}",
                        )
                    )
                    continue
                retained = CityCalibration(
                    city_code=retained_source.city_code,
                    version_id=retained_source.version_id,
                    temperature=retained_source.temperature,
                    min_confidence_to_pass=retained_source.min_confidence_to_pass,
                    basis="last_good_retained",
                    generation=retained_source.generation,
                    scope_revision=self._scope_revision,
                    sample_count=retained_source.sample_count,
                    positive_count=retained_source.positive_count,
                    evidence_sample_ids=retained_source.evidence_sample_ids,
                    evidence_batch_ids=retained_source.evidence_batch_ids,
                    evidence_city_codes=retained_source.evidence_city_codes,
                    fitted_at=retained_source.fitted_at,
                    serving_status="retained_last_good",
                    recalibration_error=str(exc),
                )
                self._active_city_calibrations[decision.city_code] = retained
                # 保留原始 last-good 工件（温度/血缘不变），供恢复后重试与审计对照。
                self._last_good_city_calibrations.setdefault(decision.city_code, retained_source)
                executed_decisions.append(
                    replace(
                        decision,
                        resolved_calibration=retained,
                        recalibration_succeeded=False,
                        reason=(
                            decision.reason
                            + f"；补做校准失败（{exc}），证据仍有效，恢复推荐时沿用原先校准结果"
                        ),
                    )
                )

        return RollbackScopePlan(
            plan_id=plan.plan_id,
            scope_revision=plan.scope_revision,
            created_at=plan.created_at,
            withdrawn_batch_ids=plan.withdrawn_batch_ids,
            withdrawn_sample_ids=plan.withdrawn_sample_ids,
            reason=plan.reason,
            decisions=tuple(executed_decisions),
            executed=True,
        )

    def recalibrate_cities(
        self,
        city_codes: Sequence[str] | None = None,
        *,
        raise_on_error: bool = False,
    ) -> list[CityRecalibrationResult]:
        """Explicit 补做校准 for cities; failures keep the previous good calibration."""
        with self._lock:
            if city_codes is None:
                city_codes = tuple(
                    city for city, cal in self._active_city_calibrations.items()
                    if cal.basis in {"recalibrated_after_withdrawal", "last_good_retained", "city_shared_fit", "city_independent_fit"}
                )
            results: list[CityRecalibrationResult] = []
            for city_code in city_codes:
                previous = self._last_good_city_calibrations.get(city_code) or self._active_city_calibrations.get(
                    city_code
                )
                own, borrowed, batch_ids = self._city_evidence(city_code)
                surviving = own + borrowed
                try:
                    temperature = self._fit_city_temperature(city_code, surviving)
                    at = utc_now_iso()
                    new_calibration = CityCalibration(
                        city_code=city_code,
                        version_id=self._active_version_id,
                        temperature=round(float(temperature), 4),
                        min_confidence_to_pass=(
                            previous.min_confidence_to_pass if previous is not None
                            else self._baseline_min_confidence
                        ),
                        basis="recalibrated_after_withdrawal",
                        generation=(previous.generation + 1 if previous is not None else 1),
                        scope_revision=self._scope_revision,
                        sample_count=len(surviving),
                        positive_count=sum(1 for sample in surviving if int(sample.label) > 0),
                        evidence_sample_ids=tuple(sample.sample_id for sample in surviving),
                        evidence_batch_ids=batch_ids,
                        evidence_city_codes=tuple(
                            sorted({sample.owner_city_code for sample in surviving if sample.owner_city_code})
                        ),
                        fitted_at=at,
                        serving_status="serving",
                    )
                    self._active_city_calibrations[city_code] = new_calibration
                    self._last_good_city_calibrations[city_code] = new_calibration
                    results.append(
                        CityRecalibrationResult(
                            city_code=city_code, succeeded=True, calibration=new_calibration
                        )
                    )
                except Exception as exc:  # 补做校准失败：保留最近一次有效校准
                    retained = previous
                    if retained is not None:
                        retained = CityCalibration(
                            city_code=retained.city_code,
                            version_id=retained.version_id,
                            temperature=retained.temperature,
                            min_confidence_to_pass=retained.min_confidence_to_pass,
                            basis="last_good_retained",
                            generation=retained.generation,
                            scope_revision=self._scope_revision,
                            sample_count=retained.sample_count,
                            positive_count=retained.positive_count,
                            evidence_sample_ids=retained.evidence_sample_ids,
                            evidence_batch_ids=retained.evidence_batch_ids,
                            evidence_city_codes=retained.evidence_city_codes,
                            fitted_at=retained.fitted_at,
                            serving_status="retained_last_good",
                            recalibration_error=str(exc),
                        )
                        self._active_city_calibrations[city_code] = retained
                    results.append(
                        CityRecalibrationResult(
                            city_code=city_code,
                            succeeded=False,
                            calibration=retained or self._baseline_calibration(city_code),
                            retained_previous=retained is not None,
                            error=str(exc),
                        )
                    )
                    if raise_on_error:
                        raise
            self._log_event(
                "calibration_recalibrate",
                city_codes=list(city_codes),
                succeeded=sum(1 for item in results if item.succeeded),
                failed=sum(1 for item in results if not item.succeeded),
            )
            return results

    def recalibrate(
        self,
        city_codes: Sequence[str] | None = None,
        *,
        raise_on_error: bool = False,
    ) -> list[CityRecalibrationResult]:
        """Alias for :meth:`recalibrate_cities` (补做校准)."""
        return self.recalibrate_cities(city_codes, raise_on_error=raise_on_error)

    # ------------------------------------------------------------------ failure injection / inspection

    def arm_recalibration_failure(
        self,
        city_code: str,
        *,
        times: int = 1,
        message: str | None = None,
    ) -> None:
        """Arm forced recalibration failures for a city (operations drill / test)."""
        with self._lock:
            self._forced_failures[city_code] = self._forced_failures.get(city_code, 0) + max(1, int(times))
            if message:
                self._failure_message = message

    def clear_recalibration_failures(self, city_code: str | None = None) -> None:
        with self._lock:
            if city_code is None:
                self._forced_failures.clear()
            else:
                self._forced_failures.pop(city_code, None)

    def set_recalibrator(self, hook: RecalibratorHook | None) -> None:
        """Replace the fitting hook (used by tests to simulate deterministic failures)."""
        with self._lock:
            self._recalibrator = hook

    def list_plans(self, *, limit: int = 50) -> list[RollbackScopePlan]:
        with self._lock:
            return list(reversed(list(self._plans.values())))[: max(1, int(limit))]

    def get_plan(self, plan_id: str) -> RollbackScopePlan | None:
        with self._lock:
            return self._plans.get(plan_id)

    def get_city_calibration(self, city_code: str) -> CityCalibration:
        with self._lock:
            return self.pin_snapshot().calibration_for(city_code)

    def withdrawn_sample_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._withdrawn_sample_ids))

    def status_summary(self) -> dict[str, Any]:
        with self._lock:
            return {
                "active_calibration_version_id": self._active_version_id,
                "scope_revision": self._scope_revision,
                "registered_batch_count": len(self._batches),
                "registered_sample_count": len(self._samples),
                "withdrawn_sample_count": len(self._withdrawn_sample_ids),
                "rollback_plan_count": len(self._plans),
                "known_version_ids": sorted(self._versions),
                "serving_city_calibrations": {
                    city: calibration.to_dict()
                    for city, calibration in sorted(self._active_city_calibrations.items())
                },
                "pending_forced_failures": dict(self._forced_failures),
                "recent_events": list(self._event_log[-10:]),
            }

# Convenience aliases for callers that name the component after the calibration registry
# or the rollback/version-switch responsibility.
CalibrationRegistry = CalibrationVersionService
CalibrationRollbackService = CalibrationVersionService
CalibrationVersionSwitchService = CalibrationVersionService
CalibrationRollbackPlanner = CalibrationVersionService
