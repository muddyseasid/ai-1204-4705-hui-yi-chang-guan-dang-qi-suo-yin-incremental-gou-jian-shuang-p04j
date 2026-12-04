# 工程深度与验收登记

- 项目名称：会议场馆档期索引增量构建与爽约撤单回滚引擎（`venue_slot_index`）
- 领域：AI/ML - 搜索与推荐
- 规模：精简
- 运行形态：CLI/API（纯 Python 3.11 标准库 + SQLite WAL）
- 策略配置：`configs/venue_policy.json`

## 功能模块

| 编号 | 模块名 | 职责说明 | 核心文件 | 独立测试 |
| --- | --- | --- | --- | --- |
| M1 | `slot_changelog` | 场馆档期变更流摄入、半开区间 `[start, end)` 切分与脏变更隔离 | `src/venue_slot_index/slot_changelog/contracts.py`, `src/venue_slot_index/slot_changelog/interval_parser.py`, `src/venue_slot_index/slot_changelog/service.py` | `tests/test_slot_changelog.py` |
| M2 | `timegrid_indexer` | 场馆设施词法倒排与时段位图/容量向量双路增量分片构建 | `src/venue_slot_index/timegrid_indexer/contracts.py`, `src/venue_slot_index/timegrid_indexer/dual_shard_builder.py`, `src/venue_slot_index/timegrid_indexer/service.py` | `tests/test_timegrid_indexer.py` |
| M3 | `publish_fence` | 分片发布栅栏、生效窗重叠检测与乐观锁世代递增提交 | `src/venue_slot_index/publish_fence/contracts.py`, `src/venue_slot_index/publish_fence/epoch_guard.py`, `src/venue_slot_index/publish_fence/service.py` | `tests/test_publish_fence.py` |
| M4 | `cancel_retractor` | 爽约与临时维护撤单处理、墓碑记录与快照回滚恢复 | `src/venue_slot_index/cancel_retractor/contracts.py`, `src/venue_slot_index/cancel_retractor/retraction_engine.py`, `src/venue_slot_index/cancel_retractor/service.py` | `tests/test_cancel_retractor.py` |
| M5 | `availability_scan` | 绑定激活分片世代的多路检索、异构融合、稳健标准化与批查询不变性 | `src/venue_slot_index/availability_scan/contracts.py`, `src/venue_slot_index/availability_scan/hybrid_ranker.py`, `src/venue_slot_index/availability_scan/service.py` | `tests/test_availability_scan.py` |
| M6 | `stale_detector` | 分片版本指纹校验、陈旧查询缓存拦截失效与漂移告警 | `src/venue_slot_index/stale_detector/contracts.py`, `src/venue_slot_index/stale_detector/drift_monitor.py`, `src/venue_slot_index/stale_detector/service.py` | `tests/test_stale_detector.py` |
| M7 | `booking_receipt` | 档期检索/发布/撤单回滚审计台账、空态核验与链式对账摘要 | `src/venue_slot_index/booking_receipt/contracts.py`, `src/venue_slot_index/booking_receipt/audit_ledger.py`, `src/venue_slot_index/booking_receipt/service.py` | `tests/test_booking_receipt.py` |

## 陷阱登记

| 陷阱编号 | 工程陷阱说明 | 处理机制 | 处理位置 | 测试 |
| --- | --- | --- | --- | --- |
| TRAP-23 | 档期时间槽半开区间 `[start, end)` 归属判定，相邻档期不冲突不漏算 | 统一使用 `start_min <= t < end_min` 与 `a.start < b.end and b.start < a.end` 判定，30 分钟桶切分右边界取 `(end_min - 1) // gran`，相邻档期位图零重叠且合计时长精确 | `src/venue_slot_index/slot_changelog/interval_parser.py`, `src/venue_slot_index/slot_changelog/service.py` | `tests/test_slot_changelog.py::TestSlotChangelog::test_trap23_half_open_adjacent_intervals_no_conflict_and_no_double_count` |
| TRAP-25 | 档期索引版本生效窗重叠检测与冲突标记 | 发布前扫描同分区全部 `ACTIVE` 世代并按半开区间计算重叠段；禁止覆盖时返回 `WINDOW_OVERLAP_CONFLICT` 与冲突跨度，相邻窗口放行 | `src/venue_slot_index/publish_fence/epoch_guard.py`, `src/venue_slot_index/publish_fence/service.py` | `tests/test_publish_fence.py::TestPublishFence::test_trap25_effective_window_overlap_conflict_detected_when_supersede_disabled` |
| TRAP-26 | 索引发布乐观锁校验，拒绝陈旧修订覆盖最新分片 | 在 SQLite `BEGIN IMMEDIATE` 事务中校验 `expected_revision == current_revision` 并执行 CAS 更新 `fence_cursors`，陈旧写请求返回 `OPTIMISTIC_LOCK_CONFLICT` | `src/venue_slot_index/publish_fence/epoch_guard.py`, `src/venue_slot_index/publish_fence/service.py` | `tests/test_publish_fence.py::TestPublishFence::test_trap26_optimistic_lock_rejects_stale_revision_overwrite` |
| TRAP-32 | Welford 在线方差标准化大偏移量防灾难性抵消与零方差除零保护 | 采用单遍 Welford 递推计算均值与方差避免 `E[X^2]-E[X]^2` 在 `1e9` 偏移下的精度崩溃，标准差 `<= 1e-12` 时返回中性 `0.0` | `src/venue_slot_index/availability_scan/hybrid_ranker.py` | `tests/test_availability_scan.py::TestAvailabilityScan::test_trap32_welford_large_offset_stability_and_zero_variance_guard` |
| TRAP-43 | 全满档/零可用场馆检索与评测指标防 `0/0` 崩溃并返回明确状态码 | 无可用场馆或空语料时返回 `NO_AVAILABLE_VENUE`/`EMPTY_CORPUS`、`empty_state=True` 及归因计数，检索指标在空集合下安全返回 `0.0` 并写入空态核验回执 | `src/venue_slot_index/availability_scan/hybrid_ranker.py`, `src/venue_slot_index/booking_receipt/audit_ledger.py` | `tests/test_availability_scan.py::TestAvailabilityScan::test_trap43_all_booked_or_zero_available_returns_explicit_status_and_safe_metrics` |
| TRAP-50 | 词法相关性与时段贴合度异构分数校准/RRF 融合，线性缩放不破坏排序 | 结合倒数排名融合（RRF）与 Welford Z-score 标准化，对任一通道施加正线性缩放 `alpha*s + beta (alpha>0)` 排序与融合分保持严格不变 | `src/venue_slot_index/availability_scan/hybrid_ranker.py` | `tests/test_availability_scan.py::TestAvailabilityScan::test_trap50_heterogeneous_fusion_scale_invariant_vs_naive_linear_sum` |
| TRAP-53 | 单条档期检索与批量检索输出逐项一致（Batch Invariance） | `scan_batch` 固定分片世代后按单条查询独立计算 BM25、时段贴合与 Welford 标准化，禁止跨查询池化统计，确保逐项结果与 `scan_single` 完全一致 | `src/venue_slot_index/availability_scan/service.py` | `tests/test_availability_scan.py::TestAvailabilityScan::test_trap53_batch_invariance_matches_single_scan_item_by_item` |
| TRAP-54 | 爽约撤单或分片版本变更后陈旧可用性缓存自动失效重算 | 缓存记录绑定四元组版本指纹 `(generation_id, shard_digest, policy_digest, tombstone_watermark)`，任一维度漂移即标记失效、落盘漂移告警并触发实时重算 | `src/venue_slot_index/stale_detector/drift_monitor.py`, `src/venue_slot_index/stale_detector/service.py` | `tests/test_stale_detector.py::TestStaleDetector::test_trap54_auto_invalidates_cache_after_retraction_watermark_and_digest_change` |
