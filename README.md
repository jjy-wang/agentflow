# AgentFlow —— 可恢复、可审批、可回放的 Agent 运行时

基于 **LangGraph + FastAPI** 的 Agent 运行时：把"模型能调用工具"做成"长任务跑得稳、断线能续、风险操作有人兜底"。

```
Java/Spring Boot 版已完成重构为 Python 版（LangGraph 负责编排，其余自研）
主代码 2,842 行 / 35 文件 | 测试 675 行 / 12 文件（72 用例 + 2 集成用例）
```

---

## 解决的问题

| 问题 | 现实表现 | 这里的做法 |
|---|---|---|
| 长任务不可控 | 模型反复调同一工具、无限重试、单次 run 烧穿预算 | 五道闸（步数 / 工具数 / 墙钟 / token / 重复指纹） |
| 任务不可恢复 | 进程重启、客户端断线，进度全丢 | LangGraph checkpoint + `Last-Event-ID` 事件回放 |
| 高风险操作不可放行 | 删资产、下线机器只能整条链路禁止 | HITL：高风险工具挂起、审批后从 checkpoint 续跑、工具恰好执行一次 |
| 模型输出不合协议 | 半截 JSON 直接判 run 失败 | 协议守卫：回灌协议说明自愈，限 2 次且计入步数预算 |
| 记忆召不回 | 阈值过滤把召回名额吃光 / 口语化 query 向量不命中 | 候选窗口 topK×3 + 关键词字面兜底（附离线评测夹具） |
| 重试与超额调用 | 客户端超时重试造出重复 run；单租户把配额打满 | `Idempotency-Key` 幂等 + 租户令牌桶 + Prometheus 指标 |

## 架构

```mermaid
flowchart LR
    C[Client] -->|POST /runs| API[FastAPI]
    C -->|POST /runs/stream| API
    C -->|GET /runs/{id}/events<br/>Last-Event-ID| API
    API --> RT[AgentRuntime<br/>run 生命周期 / 状态落库]
    RT --> G[LangGraph StateGraph]

    subgraph Graph
        P[prepare<br/>稳定前缀 + 记忆注入] --> A[agent<br/>模型 + 协议守卫]
        A -->|tool_calls| T[tools<br/>有界并行 + 幂等 + 审批]
        A -->|协议违规| R[protocol_retry]
        R --> A
        T --> GD[guard<br/>五道闸]
        GD --> A
    end

    T -->|高风险| INT[interrupt 挂起]
    INT -->|POST /approvals/{id}/approve| RT
    RT -->|Command resume| G

    A --> LLM[ChatModel<br/>mock / OpenAI 兼容]
    T --> TOOLS[7 个内置工具]
    T --> MEM[(pgvector 长期记忆)]
    RT --> EV[(t_run_event<br/>PG 主 / Redis 热备)]
    RT -.checkpoint.-> CP[(LangGraph saver)]
    API -->|SSE| C
```

## 快速开始

```bash
# 1) 全栈（PG + pgvector、Redis、API）
docker compose up --build

# 2) 只跑 API（需要已有 PG/Redis）
pip install -e ".[dev]"
python -m agentflow.main

# 3) 无中间件跑通全流程（测试与演示用）
AGENTFLOW_STORE=local python -m agentflow.main
```

```bash
# 同步执行
curl -s -X POST localhost:8080/v1/agent/runs \
  -H 'X-Api-Key: demo-key-123456' -H 'Content-Type: application/json' \
  -d '{"query":"排查一下资产和漏洞"}'

# 流式执行（SSE，响应头带 X-Run-Id）
curl -N -X POST localhost:8080/v1/agent/runs/stream \
  -H 'X-Api-Key: demo-key-123456' -H 'Content-Type: application/json' \
  -d '{"query":"查询 10.0.0.1 的资产"}'

# 断线重连：只补发 seq > 上一次收到的事件
curl -N localhost:8080/v1/agent/runs/<runId>/events \
  -H 'X-Api-Key: demo-key-123456' -H 'Last-Event-ID: 7'

# 高风险操作 → 挂起 → 审批 → 续跑
curl -s -X POST localhost:8080/v1/agent/runs \
  -H 'X-Api-Key: demo-key-123456' -H 'Content-Type: application/json' \
  -d '{"query":"帮我删除 asset-001"}'          # status=WAITING_APPROVAL, approval_id=...
curl -s -X POST localhost:8080/v1/agent/approvals/<approvalId>/approve \
  -H 'X-Api-Key: demo-key-123456' -H 'Content-Type: application/json' -d '{"by":"alice"}'

# 幂等：同一个 Idempotency-Key 重复提交只会创建一个 run
curl -s -X POST localhost:8080/v1/agent/runs \
  -H 'X-Api-Key: demo-key-123456' -H 'Idempotency-Key: req-001' \
  -H 'Content-Type: application/json' -d '{"query":"排查一下资产和漏洞"}'

# 观测与取消
curl -s localhost:8080/metrics | head -20
curl -s localhost:8080/readyz
curl -s -X POST localhost:8080/v1/agent/runs/<runId>/cancel -H 'X-Api-Key: demo-key-123456'
```

## 三个特色能力

**1. 可恢复的人工审批（HITL）**
高风险工具在 `tools` 节点执行前整批预判，命中即 `interrupt()` 挂起：run 落 `WAITING_APPROVAL`、事件携带 `approvalId/tool/args/pending[]`，挂起期间**不占线程、不执行任何工具**。审批通过后用 `Command(resume=…)` 从 checkpoint 续跑，只补执行挂起的那批工具；`(run_id, step_index)` 保证审批单唯一，`PENDING → APPROVED` 用 CAS 保证只生效一次，`(run_id, tool_call_id)` 保证工具恰好执行一次。审批等待时间不计入墙钟预算。

**2. SSE 断线回放**
每个事件由 `UPDATE t_run SET event_seq = event_seq + 1 RETURNING` 分配 seq，`(run_id, seq)` 主键兜底幂等；PG 是事实来源，Redis 存最近 500 条 / 30 分钟热备。重连只需带 `Last-Event-ID`，服务端先补历史再跟随实时，客户端不会丢事件、不会重复收到同一 seq。

**3. 记忆检索 + 离线评测**
写入按 `content_hash` 去重；召回先取 `topK×3` 候选，再按 `score = similarity × weight × exp(-λ·天数)` 重排截断；向量颗粒无收时用关键词字面兜底（`ILIKE` / 子串），解决"口语化 query 一条都召不回"。`scripts/eval_recall.py` 用 10 查询 × 10 候选的离线夹具对比"窗口 = topK"与"窗口 = topK×3"：**Recall@5 0.50 → 1.00，Precision@5 0.20 → 0.40**（离线夹具，不是线上 A/B）。

## 五道闸与协议自愈

| 闸 | 阈值 | 触发 |
|---|---|---|
| 最大步数 | 12 | 终止，`MAX_STEPS` |
| 工具调用总数 | 8 | 终止，`MAX_TOOL_CALLS` |
| 墙钟 | 120s（不含审批等待） | 终止，`WALL_CLOCK_TIMEOUT` |
| token 预算 | 32k | 终止，`TOKEN_BUDGET` |
| 重复调用指纹 | 连续 2 次相同 `(工具, 参数)` | 终止，`REPEAT_CALL` |

输出协议：assistant 必须是"纯文本"或"合法 tool_calls"。违规时不判死，而是把错误 + 协议说明作为 system 消息回灌，限 2 次、计入步数预算，第 3 次以 `PROTOCOL_INVALID` 失败。

## 平台治理（大厂标配）

| 能力 | 实现 | 语义 |
|---|---|---|
| HTTP 幂等 | `Idempotency-Key` + Redis `SET NX`（无 Redis 时进程内） | 重复提交返回同一个 run，响应头 `Idempotent-Replayed: true`；并发重复返回 409 |
| 租户限流 | 令牌桶（Redis Lua 原子；无 Redis 降级进程内桶） | 超限返回 429 + `Retry-After`，容量/速率由 `AGENTFLOW_QUOTA_PER_MINUTE` 控制，0 = 关闭 |
| 指标 | `/metrics` Prometheus 文本 | run 状态计数、run 时长直方图、LLM TTFT、token、工具耗时；只有低基数标签 |
| 探针 | `/healthz`（存活）、`/readyz`（存储 + Redis 就绪） | 就绪失败返回 `degraded`，不伪装成 ok |
| 取消传播 | `POST /runs/{id}/cancel` | 运行中任务 `cancel()`、收尾 `CANCELED` + `run.canceled`；终态返回 `NOT_CANCELABLE` |
| 审批超时 | 后台对账任务（间隔可配） | `PENDING` 超过 `approval_timeout_minutes` → `EXPIRED`，run 以 `APPROVAL_TIMEOUT` 收敛 |

## 测试与实测

```bash
python -m pytest -q                     # 72 passed, 2 skipped（PG/Redis 集成用例默认跳过）
AGENTFLOW_TEST_PG=1 python -m pytest tests/test_pg_integration.py   # 需 docker compose up
python scripts/eval_recall.py           # 离线召回对比
python scripts/bench.py --concurrency 20 --rounds 5
```

| 指标 | 数值 | 口径 |
|---|---|---|
| 用例 | 72 通过 / 2 跳过 | `pytest`，本地存储，mock 模型 |
| 并发压测 | 100/100 成功，164.68 runs/s | 单进程、local 存储、mock 模型（测的是编排开销，不含真实模型延迟） |
| 延迟 | P50 106.6 / P95 161.1 / P99 163.1 ms | 同上，20 并发 × 5 轮 |
| 召回 | Recall@5 0.50→1.00，Precision@5 0.20→0.40 | 离线夹具 10×10，**非线上 A/B** |

不能写"百万 QPS""高可用多活""任务成功率 95%"——没有对应实验，一问就露。

## 目录

```
agentflow/
├── agent/            # LangGraph 图：state / nodes / guard / prompt / context
├── api/              # FastAPI 路由：同步、SSE、回放、审批
├── approval/         # 审批服务（CAS）
├── events/           # 事件总线（seq、PG + Redis、follow）
├── llm/              # 模型工厂（mock / OpenAI 兼容）+ embedding
├── memory/           # 召回策略、记忆服务、离线评测
├── platform/         # HTTP 幂等、租户令牌桶、Prometheus 指标
├── storage/          # PG 与本地两套存储 + migrations
├── tools/            # 工具注册表、7 个内置工具、执行器
├── protocol.py       # 输出协议守卫
├── query.py          # query 归一化
├── config.py         # 全部配置（AGENTFLOW_* 环境变量）
└── main.py           # uvicorn 入口
tests/                # 59 个离线用例 + PG/Redis 集成用例
scripts/              # bench.py（压测）、eval_recall.py（召回评测）
docs/                 # AGENT.md（设计）、INTERVIEW.md（面试口径）、RESUME.md / RESUME-PACK.md（简历素材）
```

## 边界（面试如实说）

1. 默认单实例：事件热缓存与订阅信号是进程内的，多实例需要把订阅换成 Redis pub/sub（PG 回放已能保证正确性，只是延迟上限 2s）。
2. 没有端到端 Agent 效果评测：只有召回离线夹具与编排压测，任务成功率、答案质量未量化。
3. 工具是演示数据源（内存里的资产/漏洞表），不是真实 CMDB / 漏洞库。
4. 未接入 MCP、流式工具、多 Agent 编排——这些是路线图，不是已完成。
5. 幂等键存 Redis（TTL 24h）或进程内，未落 PG：Redis 整体丢失时幂等窗口失效，只影响重复提交的拦截，不影响 run 本身。
6. 限流是单租户维度的请求级令牌桶，不是 token 级配额；多实例共享依赖 Redis，无 Redis 时退化为进程内桶。
