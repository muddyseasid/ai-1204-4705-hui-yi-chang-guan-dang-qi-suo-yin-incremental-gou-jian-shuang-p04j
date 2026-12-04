> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 会议场馆档期索引增量构建与爽约撤单回滚引擎 (`venue_slot_index`)

面向大型会议中心与园区会务排期场景的纯 Python 3.11 标准库检索与索引引擎。将场馆可订档期变更流持续转化为原子档期索引分片，支持爽约超时释放、突发维护锁定、墓碑快照回滚以及绑定激活分片世代的多路可用场馆检索。

## 核心能力与模块架构

项目采用物理隔离的 7 个业务子包（无环 DAG 依赖，跨模块仅经公开契约与 `service.py` 衔接），底层通过 `src/venue_slot_index/core/slot_ledger.py` 使用 SQLite WAL 持久化分片世代、档期区间、发布栅栏游标、撤单墓碑、版本化查询缓存与审计回执：

- **M1 `slot_changelog`**：档期变更流摄入、半开区间 `[start, end)` 切分、相邻档期无冲突判定与异常脏变更隔离。
- **M2 `timegrid_indexer`**：场馆设施词法倒排索引与时段位图/容量向量双路增量分片构建，增量补丁与全量重建摘要一致。
- **M3 `publish_fence`**：分片发布栅栏、生效窗重叠检测与基于 `expected_revision` 的乐观锁原子提交。
- **M4 `cancel_retractor`**：爽约超时释放与临时维护锁定撤单、墓碑快照持久化及按撤单单号回滚恢复。
- **M5 `availability_scan`**：绑定激活分片世代的多路检索（Okapi BM25 词法相关性 + 时段/容量贴合度 RRF 异构校准融合、Welford 在线方差标准化、批查询不变性、全满档零可用防护）。
- **M6 `stale_detector`**：四元组版本指纹（`generation_id` / `shard_digest` / `policy_digest` / `tombstone_watermark`）校验、过期缓存自动失效与脏分片漂移告警。
- **M7 `booking_receipt`**：发布/撤单/回滚/检索/漂移巡检审计台账、空态核验归因与链式对账摘要。

## 快速运行（零第三方依赖）

环境要求：Python 3.11+（仅使用标准库，无需安装任何第三方依赖）。

### 1. 运行端到端演示与降级验收

```bash
PYTHONPATH=src python3 -m venue_slot_index.cli demo
PYTHONPATH=src python3 -m venue_slot_index.cli degraded
```

### 2. 分步 CLI 操作

```bash
# 发布基线场馆与初始档期（世代 1）
PYTHONPATH=src python3 -m venue_slot_index.cli --db ./data/demo.sqlite3 publish \
  --input sample_data/baseline_venues.json --mode baseline --expected-revision 0

# 增量发布新预订变更（世代 2）
PYTHONPATH=src python3 -m venue_slot_index.cli --db ./data/demo.sqlite3 publish \
  --input sample_data/delta_slot_updates.json --mode delta --expected-revision 1

# 爽约撤单并释放档期（世代 3）
PYTHONPATH=src python3 -m venue_slot_index.cli --db ./data/demo.sqlite3 retract \
  --retraction-id RT-3001 --venue-id VN-HALL-A1 --booking-id BK-9001 \
  --start 09:00 --end 10:30 --reason NOSHOW_TIMEOUT

# 检索 09:00-10:30 可订场馆
PYTHONPATH=src python3 -m venue_slot_index.cli --db ./data/demo.sqlite3 scan \
  --query "4k-led-wall simultaneous-interpretation" --start 09:00 --end 10:30 --min-capacity 200

# 按墓碑快照回滚误撤单（世代 4）
PYTHONPATH=src python3 -m venue_slot_index.cli --db ./data/demo.sqlite3 rollback \
  --retraction-id RT-3001
```

### 3. 启动 HTTP API 服务

```bash
PYTHONPATH=src python3 -m venue_slot_index.server
# 或使用容器编排（映射宿主机 18205 -> 容器 8000）
docker compose up --build
```

主要接口：`GET /healthz`、`GET /routes`、`POST /api/v1/baseline`、`POST /api/v1/publish`、`POST /api/v1/retract`、`POST /api/v1/rollback`、`POST /api/v1/scan`、`POST /api/v1/scan/batch`、`GET /api/v1/status`、`GET /api/v1/receipts`、`POST /api/v1/drift/sweep`。

### 4. 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

详细模块清单、工程陷阱与契约规范见 [docs/DEPTH.md](docs/DEPTH.md) 与 [docs/SPEC.md](docs/SPEC.md)。
