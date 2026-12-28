# 数据质量与 ETL 清洗规则

## 1. 脏数据注入与清洗映射

数据生成器在 120,000 条有效日志之上按 1.5% 注入 1,800 条脏数据，覆盖 6 类典型问题；ODS 层原样保留，DWD 层逐类处理：

| 脏数据类型 | 注入条数 | 清洗动作 | DWD 统计字段 |
| --- | ---: | --- | --- |
| 非法 JSON（截断） | 300 | `spark.read.json` / JsonSerDe 解析失败行丢弃，采集侧配置 `excludeEvents` 过滤空白行 | `malformed_json = 300` |
| 重复 `event_id` | 300 | 按 `event_id` 分组，`ROW_NUMBER()` 取最新一条，保证幂等 | `duplicate_event_id = 300` |
| `user_id` 为空 | 300 | 主键缺失无法归属用户，直接剔除；`session_id/device_type/city` 为空则填 `UNKNOWN` | `null_user_id = 300` |
| 非法 `event_type` | 300 | 白名单校验：`view/click/cart/order/pay`，其余剔除 | `invalid_event_type = 300` |
| 越界 `event_time` | 300 | 校验 `[2020-01-01, 当前时间+1天]` 毫秒时间戳，剔除 0、-1、超大值 | `invalid_event_time = 300` |
| 负停留时长 | 300 | 校验 `0 <= page_duration_ms <= 3600000`，剔除负值 | `invalid_duration = 300` |

本地端到端验证实测（121,800 行原始日志）：

```json
{
  "raw_lines": 121800,
  "valid_events": 120000,
  "clean_rate": 0.9852
}
```

**守恒校验**：`valid_events + 各类剔除数 = raw_lines`（`verify_report.json` 中 `valid_plus_invalid_eq_raw = true`），且 `DNU <= DAU` 逐日成立。

## 2. 关键工程细节：先清洗、后去重

初版实现将 `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_time DESC)` 放在合法性过滤之前。由于脏数据 `bad_time` 会把 `event_time` 改为 `9999999999999999`，在洗牌后的乱序输入中，该非法行会抢占去重窗口，导致同 `event_id` 的有效记录被判为重复而丢弃（实测损失 576 条有效日志，有效率从 98.52% 降至 98.05%）。

**修正方案**：在 `valid_src` CTE 中先过滤空值与异常值，再做 `event_id` 去重；Hive SQL、Spark Scala、PySpark 与本地验证引擎统一采用该顺序。修正后 120,000 条有效日志全部保留，0 误删。

## 3. 质量监控与审计

- 每日调度在 ADS 之后执行 `05_data_quality_check`：校验 `DWD 有效量 / ODS 原始量` 在 `[0.95, 1.00]`，超出阈值阻断发布并告警。
- 所有 ETL 采用 `INSERT OVERWRITE ... PARTITION (dt=...)`，重复调度不产生重复数据。
- ODS 保留原始数据 30 天（HDFS 生命周期策略），支持规则变更后历史重算。
- `etl_time` 记录处理时间，便于数据血缘与审计追踪。
