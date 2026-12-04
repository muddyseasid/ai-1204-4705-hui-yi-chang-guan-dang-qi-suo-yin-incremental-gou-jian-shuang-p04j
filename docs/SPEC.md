# 系统契约与数据规范 (`SPEC.md`)

## 1. 模块依赖拓扑（严格 DAG）

```text
slot_changelog (M1)
      │
      ▼
timegrid_indexer (M2)
      │
      ▼
publish_fence (M3) ──► cancel_retractor (M4)
      │                        │
      └──────────┬─────────────┘
                 ▼
         stale_detector (M6)
                 │
                 ▼
        availability_scan (M5)
                 │
                 ▼
         booking_receipt (M7)
```

跨模块引用仅允许访问目标子包的 `__init__.py`、`contracts.py` 或 `service.py`，严禁穿透私有算法文件。持久化状态统一由 `src/venue_slot_index/core/slot_ledger.py` 管理。

## 2. SQLite WAL 核心数据表

| 表名 | 主键 / 唯一约束 | 关键字段 | 作用说明 |
| --- | --- | --- | --- |
| `venues` | `(scope, partition_date, venue_id)` | `capacity`, `hourly_rate_cny`, `open_start_min`, `open_end_min`, `facilities_json`, `tags_json` | 场馆设施、容量与开放时间窗主数据 |
| `slot_intervals` | `(scope, partition_date, booking_id)` | `venue_id`, `start_min`, `end_min`, `state`, `generation_id` | 档期半开区间与状态（`ACTIVE` / `RETRACTED` / `MAINTENANCE_BLOCK`） |
| `dirty_events` | `id` | `event_id`, `reason_code`, `detail`, `raw_json` | 异常脏变更隔离区（倒置时间、负人数、非法操作、区间重叠） |
| `shard_generations` | `generation_id` | `revision`, `effective_start_min`, `effective_end_min`, `shard_digest`, `policy_digest`, `status` | 不可变分片世代快照（`ACTIVE` / `SUPERSEDED` / `ROLLED_BACK`） |
| `fence_cursors` | `(scope, partition_date)` | `active_generation_id`, `revision`, `shard_digest`, `policy_digest`, `tombstone_watermark` | 乐观锁原子提交游标与版本传播锚点 |
| `retraction_tombstones` | `retraction_id` | `venue_id`, `booking_id`, `reason`, `release_slot`, `pre_generation_id`, `post_generation_id`, `snapshot_json` | 撤单墓碑与回滚前状态快照 |
| `query_cache` | `cache_key` | `query_fingerprint`, `generation_id`, `shard_digest`, `policy_digest`, `tombstone_watermark`, `invalidated_at` | 版本绑定可用性检索缓存 |
| `drift_alerts` | `alert_id` | `alert_type`, `expected_digest`, `observed_digest`, `generation_id`, `detail_json` | 陈旧缓存拦截与分片摘要漂移告警 |
| `audit_receipts` | `receipt_id` | `action_type`, `generation_id`, `status_code`, `empty_state`, `summary_json` | 全流程审计台账与空态核验回执 |

## 3. 版本传播链路

1. **增量发布**：`slot_changelog` 清洗半开区间并落盘 -> `timegrid_indexer` 增量更新受影响场馆位图并重算 `shard_digest` -> `publish_fence` 校验生效窗与 `expected_revision` 后提交新世代，递增 `revision` 并更新 `fence_cursors` -> `booking_receipt` 落盘 `PUBLISH` 回执。
2. **爽约撤单与回滚**：`cancel_retractor` 保存 `pre_generation_id` 与预订快照 -> 更新 `slot_intervals`（释放为 `RETRACTED` 或锁定为 `MAINTENANCE_BLOCK`） -> 触发 `timegrid_indexer` 增量补丁并通过 `publish_fence` 原子提交（`tombstone_watermark + 1`） -> 写入 `retraction_tombstones` 与 `RETRACT`/`ROLLBACK` 回执。
3. **缓存失效与检索重算**：`availability_scan` 读取当前 `fence_cursors` -> `stale_detector` 比对四元组指纹 `(generation_id, shard_digest, policy_digest, tombstone_watermark)` -> 命中漂移时自动标记旧缓存失效、写入 `drift_alerts` 并强制从激活分片实时重算。

## 4. 关键状态码与 HTTP 契约

- `COMMITTED` (200) / `OPTIMISTIC_LOCK_CONFLICT` (409) / `WINDOW_OVERLAP_CONFLICT` (409)
- `APPLIED` (200) / `IDEMPOTENT_DUPLICATE` (200) / `ROLLED_BACK` (200) / `BOOKING_NOT_FOUND` (409) / `ROLLBACK_NOT_FOUND` (404)
- `OK` (200) / `NO_AVAILABLE_VENUE` (200, `empty_state=true`) / `EMPTY_CORPUS` (200, `empty_state=true`) / `NO_ACTIVE_SHARD` (200, `empty_state=true`) / `INVALID_QUERY` (200, `empty_state=true`)
