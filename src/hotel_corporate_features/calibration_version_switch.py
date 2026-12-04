"""别名入口：合规校准换版与撤回回退处理。

规范实现位于 :mod:`hotel_corporate_features.calibration_versioning`，
本模块仅提供按任务语义命名的再导出，便于
``from hotel_corporate_features.calibration_version_switch import ...`` 导入。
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
    CalibrationRollbackPlanner,
    CalibrationRollbackService,
    CalibrationVersionService,
    CalibrationVersionSwitchService,
)

# Task-semantic primary name for the service in this alias module.
CalibrationVersionSwitch = CalibrationVersionService

__all__ = [
    "CalibrationRecalibrationError",
    "CalibrationSample",
    "CalibrationSampleBatch",
    "CalibrationSnapshot",
    "CalibrationVersionManifest",
    "CalibrationVersionService",
    "CalibrationVersionSwitchService",
    "CalibrationVersionSwitch",
    "CalibrationRegistry",
    "CalibrationRollbackService",
    "CalibrationRollbackPlanner",
    "CityCalibration",
    "CityRecalibrationResult",
    "RollbackScopeDecision",
    "RollbackScopePlan",
]
