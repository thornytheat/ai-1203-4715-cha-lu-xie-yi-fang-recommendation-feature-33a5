# 数据契约与配置规范

## 1. 配置文件说明

### `configs/policy_rules.json`

- `policy_bundle_version`: 企业差标规则包版本号（写入每条审计台账）。
- `price_quantization`: 货币最小量化刻度，固定为 `"0.01"`。
- `default_tax_rate` / `default_service_fee_rate`: 默认税费率与服务费率（以字符串表达供 `Decimal` 精确解析）。
- `city_tier_caps`: 未命中显式时间窗时的城市等级 × 职级兜底每晚房费上限。
- `policy_windows`: 含 `rule_id`、`version`、`city_tier`、`employee_grade`、`max_nightly_cap`、`breakfast_allowance`、`max_commute_km`、`require_free_cancel`、`effective_from`、`effective_to`、`interval_bounds` 的规则集合。

### `configs/feature_codec_registry.json`

- `codec_code_version`: 编码器逻辑版本号，变更时会触发缓存键旋转。
- `v1_to_v2_column_map`: `v1` 历史列名到 `v2` 标准列名的映射字典。
- `vocabularies`: `breakfast_tier`、`refund_policy_code`、`chain_group_code` 离散词表索引。
- `continuous_scalers`: `contract_rate_cny`、`commute_distance_km`、`historical_fulfillment_rate` 的分箱边界、均值、标准差与有效值域。
- `calibration`: 温度缩放初值 `temperature`、马氏距离阈值 `ood_mahalanobis_threshold`、能量阈值 `ood_energy_threshold` 及放行门槛 `min_confidence_to_pass`。
- `fusion_ranking`: RRF 常数 `rrf_k`、四路权重 `channel_weights`、IPS 衰减系数 `ips_position_decay` 与最小倾向截断 `ips_clip_min`。
- `fallback_priors`: 经验贝叶斯平滑强度 `smoothing_strength`、全局先验值与 `lookback_days` 历史时间窗长度。

## 2. `v1 -> v2` 特征 Schema 演进映射

| v1 遗留字段 | v2 标准字段 | 类型放宽兼容规则 |
|---|---|---|
| `corp_price` | `contract_rate_cny` | 支持 `Decimal`、数值、带 `¥`/`CNY`/千分位逗号的字符串，统一量化至 `0.01` |
| `bfast_flag` | `breakfast_tier` | 支持 `bool`、`int (0..3)`、中文别名（`无早`/`单早`/`双早`/`行政早`）及标准枚举 |
| `cancel_rule` | `refund_policy_code` | 支持数字编码 `0..3`、`strict`/`free_18h`/`flexible` 等历史别名映射 |
| `dist_km` | `commute_distance_km` | 支持数字及字符串小数转换 |
| `star_lvl` | `property_star_rating` | 支持整数、浮点数及 `三星`/`准四`/`四星`/`五星` 文本归一 |
| `brand_grp` | `chain_group_code` | 统一小写品牌集团编码 |
| `biz_zone` | `district_code` | 商圈代码映射 |
| `invoice_ok` | `vat_invoice_supported` | 支持 `bool`、`0/1`、`yes/no/ok` 布尔归一化 |
| `hist_fulfill` | `historical_fulfillment_rate` | 支持空值（触发冷启回退）、小数或百分号字符串（如 `"96%"`） |
| `corp_score_raw` | `base_compliance_logit` | 支持空值（触发冷启回退）、数值或字符串 |

## 3. SQLite WAL 持久化表结构

- `hotel_feature_vault.sqlite3`（WAL 模式）：
  - `hotel_feature_snapshots`: 主键 `(hotel_id, room_plan_id)`，保存规范化 `v2` 特征及 `evolution_json` 迁移视图。
  - `historical_stay_events`: 主键 `event_id`，按 `(city_code, event_timestamp)` 建索引供点时窗检索。
- `booking_feature_audit.sqlite3`（WAL 模式）：
  - `booking_audit_ledger`: 主键 `audit_id`，索引 `(request_id, recorded_at)` 与 `feature_config_hash`，记录规则版本、编码哈希、降级计数、OOD 计数及规范化载荷 `payload_sha256`；另含 `calibration_version_id`、`calibration_scope_revision`、`calibration_snapshot_id` 三列，把每条台账与当次推荐钉住的校准版本快照绑定（旧库启动时自动 `ALTER TABLE` 补列）。

## 4. 约定状态码语义

- `evaluation_status`: `ok` / `empty_candidates` / `no_compliant_candidates`
- `ranking_status`: `ok` / `empty_eligible_pool`
- `resolution_status`: `matched` / `conflict_detected_strict_cap_applied` / `fallback_tier_cap`
- `OfflineMetricReport.status`: `ok` / `empty_input` / `no_positive_samples`

## 5. 合规校准换版与撤回回退范围（`calibration_versioning`）

### 5.1 配置字段（`configs/feature_codec_registry.json` 的 `calibration_versioning`）

- `default_version_id`: 未登记任何版本时的默认（旧版全局）校准版本号，默认 `calib-v1-global`，基线温度/门槛取 `calibration.temperature` / `calibration.min_confidence_to_pass`。
- `min_independent_samples`: 判定城市「有独立有效证据」所需的本市自有活跃样本下限（默认 4；场景样本每城 12 条）。
- `min_fit_samples` / `require_label_balance`: 温度拟合的最小样本数与正负标签齐全要求。
- `rollback_borrowed_without_independent`: 借用过撤回批次但无本市独立证据的城市是否范围化回退旧版基线（默认 `true`）。
- `legacy_baseline_temperature` / `legacy_min_confidence_to_pass`: 无有效城市证据时的旧版全局基线；若当前版本声明了 `parent_version_id` 且父版本已登记，则优先取父版本清单的基线参数。

### 5.2 核心数据契约

- `CalibrationSample`: `sample_id`、`logit`、`label(0/1)`，以及登记时回填的 `batch_id`、`owner_city_code`。
- `CalibrationSampleBatch`: `batch_id`、`owner_city_code`（样本所在城市）、`shared_city_codes`（多城共用/借用城市）、`samples`、`status`（`active`/`partially_withdrawn`/`withdrawn`）、撤回时间与原因。
- `CityCalibration`: 某城市在某版本下实际服务的 `temperature`、`min_confidence_to_pass`、`basis`、`generation`、`scope_revision`、证据血缘 `evidence_sample_ids` / `evidence_batch_ids` / `evidence_city_codes`、`serving_status`（`serving`/`retained_last_good`/`baseline_rollback`）与 `recalibration_error`。
  - `basis` 取值：`city_independent_fit`（仅本市独立样本）、`city_shared_fit`（含共用借用批次）、`recalibrated_after_withdrawal`（撤回后补做成功）、`last_good_retained`（补做失败沿用原结果）、`legacy_baseline` / `version_baseline` / `config_default`（基线回退）。
- `CalibrationVersionManifest`: 不可变版本清单（`version_id`、`parent_version_id` 即旧版、`status`、版本基线参数、逐城 `CityCalibration`）。
- `RollbackScopeDecision`: 逐城判定 `role`（`sample_owner`/`borrower`/`owner_and_borrower`/`unaffected`）、`affected`、命中的 `affected_batch_ids` 与 `withdrawn_sample_ids_used`、撤回后 `independent_sample_count` / `independent_evidence_valid`、`disposition`（`unchanged`/`recalibrate`/`rollback_baseline`）、执行后的 `resolved_calibration` 与 `recalibration_succeeded`。
- `RollbackScopePlan`: `plan_id`、`scope_revision`、撤回批次/样本集合、`decisions` 与汇总计数；`CalibrationSnapshot`: 一次推荐钉住的不可变快照（`snapshot_id`、`version_id`、`scope_revision`、逐城工件），`calibration_for(city_code)` 对未知城市返回版本基线工件。

### 5.3 回退范围判定规则（服务判定，而非整版或仅样本城）

1. 撤回（整批 `withdraw_batches` 或单样本 `withdraw_sample_ids`）把样本 id 加入永久排除集；任何后续温度拟合的证据池只含未撤回样本。
2. 对每个在役城市校准，若其证据血缘（`evidence_sample_ids`/`evidence_batch_ids`）与撤回集合相交，则为 affected；否则 `unchanged`。
3. affected 城市重算撤回后证据：本市自有活跃样本达到 `min_independent_samples` 且标签有效 → `recalibrate`（用剩余有效证据补做城市校准，不整版退回旧版）；否则按配置 `rollback_baseline`（范围化回退旧版全局基线，终止失去依据的放行）。
4. 补做校准逐城隔离异常：失败时把该城在役工件替换为 `last_good_retained` 视图（温度/门槛/血缘与原结果一致），推荐恢复后决策与原先相同；清除故障后可显式 `recalibrate_cities` 重试，成功工件血缘只含未撤回证据。
5. 并发一致性：`CalibrationVersionService` 内部 `RLock` 保护版本指针与状态；`run_recommendation` 在评估前调用一次 `pin_snapshot()`，整批评估、排序门槛与审计 `record_decision(calibration_snapshot=...)` 共用同一快照。响应内每条 `ComplianceEvaluation` 带 `calibration_snapshot_id`/`calibration_version_id`/`calibration_scope_revision`/`calibration_basis`，审计台账三列与 `audit_payload.calibration_versioning` 绑定同一快照；HTTP 校准管理与推荐路由共用服务器 `pipeline_lock` 串行化管理操作。

### 5.4 场景样例

`sample_data/calibration_rollback_scenario.json` 描述「SH 所有的多城共用批次 `BATCH-MULTI-SHARED-01`（HZ/NJ 借用）撤回，SH 另有独立批次、GZ 完全独立」的完整时序，可通过 `hotel-corporate-features calibration-rollback --scenario ...` 或 `CorporateHotelRecommendationPipeline.run_calibration_rollback_scenario` 复放；对应测试见 `tests/test_calibration_version_switch.py`。
