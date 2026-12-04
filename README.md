> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# hotel_corporate_features — 差旅协议房推荐特征引擎

面向企业差旅采购系统策略员的 Python 3.11 纯标准库后端引擎，负责在线处理多版本协议酒店特征（`v1/v2`）、差标生效区间校验、冷启缺失先验回退、置信度校准与离群拒识、多路异构房型排序以及可复放的 SQLite WAL 审计台账。

## 核心能力

- **差标解析与费用精算 (`travel_policy_codec`)**：按城市等级与职级解析差标规则，支持区间开闭边界（`[)` / `[]` / `()` / `(]`）重叠冲突检测，使用 `Decimal` 最小货币刻度精确累加多晚房费与税费。
- **多版本特征存储 (`hotel_feature_vault`)**：基于 SQLite WAL 持久化协议房特征与历史履约观测，自动完成 `v1 -> v2` 列改名映射与类型放宽归一。
- **编码兼容与缓存失效 (`encoder_compat_layer`)**：执行特征转换阶段 DAG 拓扑环检测，并以「代码版本 + 配置哈希 + 上游输入摘要」构造缓存键，词表或分箱超参改动后自动失效旧缓存。
- **防穿越冷启回退 (`cold_property_fallback`)**：新签约或特征缺失协议酒店按商圈/品牌/星级层级回退平滑先验，严格截断 `event_timestamp < booking_timestamp` 历史窗口。
- **合规校准与安全空返回 (`compliance_score_eval`)**：温度缩放降低校准误差 ECE，结合马氏距离与能量门限对分布外异常特征触发拒识，并在空候选或全不合规池下安全返回。
- **校准换版与撤回范围化回退 (`calibration_versioning`)**：校准样本按批次登记城市归属与多城共用血缘；新版城市校准启用后，共用批次撤回时服务按「当前生效校准的证据血缘是否命中撤回样本」逐城判定回退范围——仍有本市独立有效证据的城市用剩余样本补做校准（补做失败则沿用最近一次有效校准），只借用过撤回批次的城市范围化退回旧版全局基线，未命中城市保持不变；撤回样本永久排除出后续拟合。每次推荐钉住不可变校准快照，房型去留与审计台账绑定同一校准版本/快照，换版并发不错版。
- **异构多路融合去偏 (`room_bundle_ranker`)**：对协议价余量、含早、退改、通勤四路异构分数执行分位数校准与 RRF 秩融合，并引入 IPS 曝光位置纠偏。
- **审计台账与原子快照 (`booking_feature_audit`)**：SQLite WAL 绑定差标规则版本、编码配置哈希与决策摘要 SHA-256，支持 `os.replace` 原子 JSON 快照导出。

## 快速开始（零第三方依赖）

要求：Python 3.11+（仅使用标准库，无需安装任何第三方依赖）。

```bash
# 1. 运行全套单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 2. 正常场景推荐演示
PYTHONPATH=src python3 -m hotel_corporate_features recommend \
  --input sample_data/corporate_booking_normal.json \
  --history sample_data/historical_stay_observations.jsonl

# 3. 脏数据场景（含重叠差标、v1 演进列、未来观测拦截与 OOD 拒识）
PYTHONPATH=src python3 -m hotel_corporate_features recommend \
  --input sample_data/corporate_booking_dirty.json \
  --history sample_data/historical_stay_observations.jsonl

# 4. 启动标准库 HTTP API（容器内 8000，compose 映射宿主 18334）
PYTHONPATH=src python3 -m hotel_corporate_features serve --host 127.0.0.1 --port 18334

# 5. 校准换版 + 多城共用样本撤回的范围化回退场景（含补做失败沿用原结果）
PYTHONPATH=src python3 -m hotel_corporate_features calibration-rollback \
  --scenario sample_data/calibration_rollback_scenario.json \
  --output var/calibration_rollback_report.json
```

## HTTP 接口清单

| 方法 | 路径 | 用途 |
|---|---|---|
| `GET` | `/healthz` | 服务健康状态、WAL 模式与当前特征编码配置哈希 |
| `GET` | `/routes` | 查看所有可用接口 |
| `POST` | `/api/v1/policies/validate` | 校验差标规则窗口重叠并解析订房上下文 |
| `POST` | `/api/v1/features/store` | 写入 `v1/v2` 酒店协议房特征至 WAL 库 |
| `POST` | `/api/v1/recommendations/rank` | 执行 7 模块合规协议房排序与审计落账（绑定本次钉住的校准版本快照） |
| `GET` | `/api/v1/audit/records` | 查询审计台账记录 |
| `POST` | `/api/v1/audit/export` | 原子导出审计 JSON 快照 |
| `POST` | `/api/v1/calibration/samples/ingest` | 登记带城市归属/共用血缘的校准样本批次 |
| `POST` | `/api/v1/calibration/versions/activate` | 构建并/或激活校准版本（换版） |
| `GET` | `/api/v1/calibration/snapshot` | 查看当前不可变校准版本快照与逐城校准工件 |
| `POST` | `/api/v1/calibration/rollback/plan` | 仅判定撤回样本的逐城回退范围（dry-run，不变更状态） |
| `POST` | `/api/v1/calibration/withdraw` | 撤回共用批次、排除样本、判定并执行范围化回退（可注入补做失败） |
| `POST` | `/api/v1/calibration/recalibrate` | 执行补做校准；失败城市沿用最近一次有效校准 |
| `GET` | `/api/v1/calibration/plans` | 查询已记录的回退范围计划 |
| `GET` | `/api/v1/calibration/status` | 校准注册表、版本与在役城市工件摘要 |

## 文档导航

- 模块划分、DAG 依赖与 9 条陷阱落地见 [docs/DEPTH.md](docs/DEPTH.md)
- 契约数据结构、配置字段与演进规则见 [docs/SPEC.md](docs/SPEC.md)
