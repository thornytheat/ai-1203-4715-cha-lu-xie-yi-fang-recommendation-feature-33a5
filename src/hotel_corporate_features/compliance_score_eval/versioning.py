"""M5 命名空间下的合规校准换版门面。

实现位于顶层子包 :mod:`hotel_corporate_features.calibration_versioning`，
此处仅做再导出，便于 `from hotel_corporate_features.compliance_score_eval
import CalibrationVersionService` 与既有 M5 导入习惯保持一致。
"""

from __future__ import annotations

from hotel_corporate_features.calibration_versioning.contracts import (
    CalibrationRecalibrationError,
    CalibrationSample,
    CalibrationSampleBatch,
    CalibrationSnapshot,
    CalibrationVersionManifest,
    CityCalibration,
    CityRecalibrationResult,
    RollbackScopeDecision,
    RollbackScopePlan,
)
from hotel_corporate_features.calibration_versioning.service import (
    CalibrationRegistry,
    CalibrationVersionService,
)

__all__ = [
    "CalibrationRecalibrationError",
    "CalibrationSample",
    "CalibrationSampleBatch",
    "CalibrationSnapshot",
    "CalibrationVersionManifest",
    "CalibrationVersionService",
    "CalibrationRegistry",
    "CityCalibration",
    "CityRecalibrationResult",
    "RollbackScopeDecision",
    "RollbackScopePlan",
]
