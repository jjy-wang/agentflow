# RESUME —— 简历物料（Python / LangGraph 版）

> AgentFlow —— 可恢复、可审批、可回放的 Agent 运行时
> 技术栈：Python 3.11、LangGraph、FastAPI、PostgreSQL 16 + pgvector、Redis、OpenAI 兼容模型、pytest

## 一、可直接粘贴的 4 条

**标题行**

```
AgentFlow | 可恢复、可审批、可回放的 Agent 运行时
Python 3.11 / LangGraph / FastAPI / PostgreSQL + pgvector / Redis
```

**一句话定位**：用 LangGraph 把 Agent 长任务的"失控、断线、越权"三类问题做成可恢复的工程问题。

1. **解决高风险工具无法放行**：把人工审批做成可恢复的挂起态——`tools` 节点执行前整批预判 `risk=HIGH`，命中即 `interrupt()` 挂起，run 落 `WAITING_APPROVAL` 且挂起期间不执行任何工具；审批通过后从 LangGraph checkpoint 续跑、只补执行挂起批次，`(run_id, step_index)` 保单唯一、`PENDING→APPROVED` 用 CAS 保只生效一次、`(run_id, tool_call_id)` 保工具恰好执行一次；审批等待时间从墙钟预算里扣除，挂起再久也不会被判超时。实测挂起期间工具调用为 0，approve 后 `deleted` 计数 0→1。

2. **解决断线即丢事件**：事件 seq 由 `UPDATE t_run … RETURNING` 原子分配，`(run_id, seq)` 主键保证唯一幂等；PG 为事实来源、Redis 存 500 条 / 30 分钟热备，客户端带 `Last-Event-ID` 重连时先补历史再跟实时，热缓存缺洞自动回退 PG，保证不丢事件、不重复 seq。

3. **解决 Agent 长任务跑飞**：实现五道闸（步数 12 / 工具 8 / 墙钟 120s / token 32k / 连续 2 次重复指纹），工具调用前按"已用 + 本轮将调用"预检，超限当轮即终止并给出错误码；模型吐出半截 JSON 时不判失败，而是把协议说明回灌自愈，限 2 次且照常计入步数预算，自愈不能成为绕过闸门的后门。

4. **解决记忆召不回**：定位到"候选窗口 = topK"时阈值过滤会吃掉召回名额（窗口内被过滤几条就少几条，窗口外的高分候选永远进不来），改为 topK×3 候选 + 阈值过滤 + 时效衰减重排后截断；离线夹具（10 查询 × 10 候选）Recall@5 0.50 → 1.00、Precision@5 0.20 → 0.40，返回条数仍严格 ≤ topK，并补关键词字面兜底解决口语化 query 一条都召不回的问题。

**备选条目**

5. **平台治理**：HTTP 层 `Idempotency-Key` + Redis `SET NX` 做幂等，重复提交返回同一个 run（响应头 `Idempotent-Replayed`），并发重复返回 409；租户级令牌桶用 Redis Lua 原子扣减，超限 429 + `Retry-After`，Redis 故障降级为进程内桶；`/metrics` 输出 run 状态、时长直方图、LLM TTFT、token 与工具耗时，只保留低基数标签。

6. **重构收益**：把 Spring Boot 版运行时重构为 Python + LangGraph，用框架的 checkpoint / interrupt 替换自研状态机与恢复任务，主代码 9,054 行 → 2,842 行，同时保留五道闸、协议自愈、审批与回放四项能力，72 个离线用例覆盖关键路径。

7. **本地压测**：单进程 + 本地存储 + mock 模型下 20 并发 × 5 轮共 100 次 run 全部成功，164.68 runs/s，P50/P95/P99 = 106.6/161.1/163.1 ms（测的是编排开销，不含真实模型延迟）。

7. **上下文与 prompt**：按 token 而非条数裁剪历史，切点落在工具结果上时向前补位避免"无源工具输出"；prompt 拆成"角色 + 按名称排序的工具 schema"稳定前缀与动态段（记忆/计划/时间），指纹只覆盖稳定前缀，使供应商前缀缓存不被动态内容打断。

## 二、数字口径（面试必问）

| 数字 | 诚实口径 |
|---|---|
| 72 用例 | `python -m pytest -q` 实测，另有 2 个 PG/Redis 集成用例默认跳过 |
| 164.68 runs/s | 单进程、local 存储、mock 模型，不含网络与真实模型延迟 |
| P50/P95/P99 = 106.6/161.1/163.1 ms | 20 并发 × 5 轮共 100 次 run，同上口径 |
| Recall@5 0.50→1.00 | 离线夹具 10×10，策略对比，不是线上 A/B |
| 9,054 → 2,842 行 | 重构前后主代码行数（Java 版 149 文件，Python 版 35 文件） |

**不要写**："百万 QPS""高可用多活""任务成功率 95%""降本 40%"——没有对应实验。

## 三、逐条证据（代码位置 + 验证命令）

### Bullet 1：可恢复的人工审批

- 挂起与续跑：`agentflow/agent/graph.py`（`tools_node` 中 `interrupt`）、`agentflow/agent/runtime.py`（`_resume`，`aupdate_state` 累加 `paused_total`）
- 审批单与 CAS：`agentflow/approval/service.py`、`agentflow/storage/pg.py`（`decide` 的 `WHERE status='PENDING'`）
- 工具三态与幂等：`agentflow/tools/executor.py`、`agentflow/tools/registry.py`

```bash
python -m pytest tests/test_approval.py -q
# 挂起为 WAITING_APPROVAL / 挂起期间无 tool.call / approve 后工具只执行一次 / 重复审批 409 / 驳回 CANCELED / 挂起超墙钟仍成功
```

### Bullet 2：断线回放

- seq 分配与事件表：`agentflow/events/bus.py`、`agentflow/storage/migrations/001_init.sql`
- 回放与兜底：`agentflow/api/app.py`（`/runs/{id}/events` 支持 `Last-Event-ID`）

```bash
python -m pytest tests/test_api.py::test_event_replay_respects_last_event_id -q
```

### Bullet 3：五道闸与协议自愈

- 闸门：`agentflow/agent/guard.py`（纯函数，逐闸单测）
- 协议：`agentflow/protocol.py`（解析 + 回灌话术）、`agentflow/agent/graph.py`（`PROTOCOL_RETRY` 事件）
- 上下文：`agentflow/agent/context.py`

```bash
python -m pytest tests/test_guard.py tests/test_protocol.py tests/test_events_and_context.py -q
```

### Bullet 4：记忆检索与离线评测

- 召回策略：`agentflow/memory/recall.py`（`rank_and_filter`、`keyword_terms`）
- 服务：`agentflow/memory/service.py`（窗口放大、关键词兜底、预检索注入）
- 评测夹具：`agentflow/memory/evaluate.py`

```bash
python scripts/eval_recall.py
# {"cases": 10, "naive": {"recall@5": 0.5, "precision@5": 0.2},
#  "windowed": {"recall@5": 1.0, "precision@5": 0.4}}
python -m pytest tests/test_memory.py tests/test_memory_eval.py -q
```

### 备选：压测与重构

```bash
python scripts/bench.py --concurrency 20 --rounds 5
# {'requests': 100, 'success': 100, 'throughput_runs_per_s': 164.68, 'p50_ms': 106.6, ...}
```

## 四、面试可直接答的取舍

- **为什么用 LangGraph**：中断/恢复需要"执行到一半的状态"。自研要么手写状态机+恢复任务，要么每次从零重放；LangGraph 的 checkpointer 提供 `aget_state` / `aupdate_state` / `Command(resume)`，把挂起-审批-续跑变成协议问题。代价是节点在 resume 时会从头重跑，节点体必须幂等。
- **为什么单 Agent**：多 Agent 的收益在角色分工，代价是上下文复制、失败面与延迟放大、成本无法归因；当前场景不需要角色隔离。
- **为什么工具失败不重试**：框架硬重试会把"参数写错"放大成 2 倍下游压力并掩盖真实错误；重试决策交给模型。
- **为什么阈值 0.75 偏保守**：宁可少召回也不放大噪声，缺的那部分由关键词字面兜底补。
- **没有做什么**：端到端效果评测、MCP、多 Agent、真实 CMDB 数据源、多实例 pub/sub。
