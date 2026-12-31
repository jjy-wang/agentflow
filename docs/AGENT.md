# AGENT —— LangGraph 编排设计

## 图结构

```
START → prepare → agent ─┬─(协议违规) → protocol_retry → agent
                         ├─(tool_calls) → tools → guard ─┬→ agent
                         └─(纯文本) → END                 └→ END
```

| 节点 | 职责 | 代码 |
|---|---|---|
| `prepare` | 归一化后的 query 做预检索、拼稳定前缀 prompt、发 `run.started`、初始化计数器与 `started_at` | `agent/graph.py` |
| `agent` | 五道闸预检 → 流式调用模型（逐段发 `llm.delta`）→ 协议解析 → 决定走工具还是收尾 | `agent/graph.py` |
| `protocol_retry` | 清空 `protocol_error` 标记，把控制权交回 `agent` 重新生成 | `agent/graph.py` |
| `tools` | 高风险预判 + `interrupt` 挂起 + 有界并行执行 + 回灌 ToolMessage | `agent/graph.py`、`tools/executor.py` |
| `guard` | 工具执行后复查步数/工具数/墙钟/token | `agent/guard.py` |

**为什么用 LangGraph 而不是手写 while 循环**：中断与恢复需要"执行到一半的状态"，
自研要么把整张图的状态机手写到数据库，要么每次从零重放。LangGraph 的
checkpointer 直接给出 `aget_state` / `aupdate_state` / `Command(resume=…)`，
于是"挂起→审批→续跑"变成了一个协议问题，而不是一堆补偿逻辑。

## 状态

`AgentState`（`agent/graph.py`）：

| 字段 | 含义 |
|---|---|
| `messages` | 对话消息（`add_messages` reducer，自动追加） |
| `step` / `tool_calls` / `tokens` | 三个计数器，闸门与指标都用它 |
| `started_at` / `paused_total` | 墙钟基准；审批等待时间累加进 `paused_total`，从耗时里扣掉 |
| `last_fingerprint` / `repeat_count` | 重复调用指纹与连续次数 |
| `pending` | 本轮待执行的 tool_calls（序列化后落 checkpoint） |
| `protocol_error` / `protocol_retries` | 协议违规标记与已重试次数 |
| `prompt_fingerprint` | 稳定前缀指纹，用于观察前缀缓存复用 |
| `terminate_reason` / `error_code` | 终止原因与错误码（`MAX_STEPS` / `REPEAT_CALL` / `PROTOCOL_INVALID` …） |

## 五道闸

实现：`agent/guard.py#check`，纯函数，单测覆盖每一道闸。

| 闸 | 阈值 | 触发行为 |
|---|---|---|
| 最大步数 | 12 | 终止，输出"已达最大步数" |
| 工具调用总数 | 8 | 终止（预检时按"已用 + 本轮将调用"计算，超限当轮就不执行） |
| 墙钟超时 | 120s | 终止，`WALL_CLOCK_TIMEOUT` |
| token 预算 | 32k | 终止，避免单 run 无限消耗 |
| 重复调用指纹 | 连续 2 次相同 | 对 `(工具名, 参数)` 做 sha256 前 16 位，连续相同即终止 |

校验时机：`agent` 调模型前（步数/token/墙钟）、拿到 tool_calls 后（工具数/重复指纹）、`guard` 节点（工具执行后再复查一次）。

## 协议自愈

模型半截 JSON / `name` 缺失 / `arguments` 不是对象时：

1. 违规输出**只以纯文本留档**，不写入 tool_calls，避免上下文里出现"有 call 无 result"的污染；
2. 追加一条 system 消息说明协议与具体错误；
3. 回到 `agent` 重新生成，最多 2 次；第 3 次以 `PROTOCOL_INVALID` 判失败；
4. 每次回灌发 `step.started{kind=PROTOCOL_RETRY, retry=n}`，并照常占用步数预算——自愈不能变成绕过闸门的后门。

对应测试：`tests/test_protocol.py`（原生 tool_calls / 代码块 JSON / 截断 JSON / 缺 name / 回灌一次成功 / 重试耗尽失败）。

## 工具执行

- **声明**：`ToolSpec(name, description, args_model, handler, risk)`，参数用 pydantic 模型，`model_json_schema()` 生成 schema 下发给模型；`render()` 输出键排序后的 JSON，保证稳定前缀字节级一致。
- **校验**：入参先过 pydantic，幻觉参数（类型错、缺必填、多字段）在进业务前被拦下，错误作为 Observation 回灌。
- **幂等**：`(run_id, tool_call_id)` 唯一约束；重复执行命中首次结果（`cached=True`），断点续跑与节点重跑都不会产生二次副作用。
- **并行**：同轮多个工具用 `asyncio.Semaphore(4)` 有界并发；`tool.call` 按原始顺序先发，`tool.result` 按完成顺序发，回灌的 ToolMessage 按原始顺序排列。
- **失败**：单工具异常转失败结果让模型自我纠正，不直接判 run 失败。

7 个内置工具：`asset_search`、`asset_detail`、`vuln_search`、`report_generate`、`asset_delete`（HIGH）、`memory_recall`、`memory_write`。

## 人工审批（HITL）

`tools` 节点内：

1. 整批预判 `risk == HIGH` 的工具；
2. `ApprovalService.request(run_id, step, tool, args)` 建单，`(run_id, step_index)` 唯一 → 节点重跑、客户端重试都复用同一张单；
3. run 置 `WAITING_APPROVAL`，发 `run.waiting_approval`（带 `pending[]` 供前端渲染审批卡片）；
4. `interrupt({...})` 挂起：不占线程，不执行工具；
5. 审批接口 `POST /v1/agent/approvals/{id}/approve|reject` 先 CAS 改单，再 `ainvoke(Command(resume={"approved": …}))`；
6. 恢复时 `aupdate_state` 累加 `paused_total`，让审批等待不计入墙钟；
7. 通过 → 只补执行挂起批次；驳回 → `CANCELED` + `run.rejected`。

**关键取舍**：审批通过后是"用快照里的参数执行"，不是"让模型重新生成参数再执行"——否则审批的人和执行的参数可能不是同一份。

## 事件与断线回放

- seq 由 `UPDATE t_run SET event_seq = event_seq + 1 RETURNING event_seq` 原子分配，`(run_id, seq)` 主键保证唯一与幂等；
- 写入顺序：PG 表 `t_run_event`（事实）→ Redis 热缓存（最近 500 条 / 30 分钟）→ 唤醒订阅者；
- 读取：优先热缓存，若热缓存起点晚于 `Last-Event-ID + 1` 则回退 PG 补洞；
- 前端不依赖连接状态：重连带 `Last-Event-ID`，或先 `GET /runs/{id}` 看状态再决定是否回放；
- 终止事件：`run.finished` / `run.failed` / `run.rejected` / `run.waiting_approval`，流到终止事件即关闭连接。

## 上下文预算

- 预算按 token 而不是条数：`agentflow.context_budget_tokens × history_ratio` 作为历史预算；
- 从最近往前装填，装不下即停；切点落在工具结果上时向前补最多 2 条，避免出现"无源工具输出"；
- 触发压缩时插入一条 `【上下文压缩】已省略 N 条消息…` 的 system 消息，原始消息不落盘、不二次摘要（避免摘要漂移）。

## Prompt 稳定性

`stable_prefix = 角色说明 + 按 name 排序的工具 schema`，动态段（长期记忆、执行计划、当前时间）一律追加在最末。
指纹 `sha256(prefix)[:16]` 只覆盖稳定前缀，因此"用户记忆变了"不会让指纹漂移；`run.started` 事件带 `promptPrefix` 便于观察复用。

## 记忆

- 写入：`content_hash` 去重（`(tenant_id, content_hash)` 唯一）；
- 召回：向量取 `topK×3` 候选 → 阈值过滤（默认 0.75）→ 时效衰减重排 → 截断 `topK`；
- 兜底：向量结果为空时用关键词 `ILIKE` 召回，命中率直接当相似度参与重排（阈值传 0）；
- 注入：每轮 run 开跑前用原始 query 召回 top 3，拼成 system prompt 的独立小节；召回失败降级为"无记忆"，不阻断 run。

## 能力对照

| # | 能力 | 实现要点 |
|---|---|---|
| A1 | ReAct 循环 | Thought→Action→Observation，上限 12 步 |
| A2 | 工具调用 | pydantic schema + 幂等 + 有界并发 + 单点失败降级 |
| A3 | 五道闸 | 步数 / 工具数 / 墙钟 / token / 重复指纹 |
| A4 | 协议自愈 | 回灌协议说明，限 2 次且计入步数 |
| A5 | 人工审批 | interrupt 挂起 + checkpoint 续跑 + 双层幂等 |
| A6 | 断线回放 | seq + `Last-Event-ID` + PG 主 / Redis 热备 |
| A7 | 上下文预算 | token 分段裁剪 + 压缩提示 |
| A8 | 长期记忆 | pgvector + 衰减重排 + 关键词兜底 + 离线评测 |
| A9 | 流式输出 | SSE 逐段 `llm.delta` + TTFT 埋点 |
| A10 | query 治理 | 清零宽字符、压缩空白、按 code point 限长 |

## 设计取舍与边界

**为什么单 Agent**：多 Agent 的收益在角色分工，代价是上下文在 Agent 间复制、失败面与延迟成倍放大、成本无法归因。当前场景（资产/漏洞/报告）不需要角色隔离，复杂度应该花在可控性上。

**为什么不自研编排**：手写引擎意味着自己维护状态机、checkpoint、恢复语义；LangGraph 把这些变成基础设施，代码量从 9,054 行降到 2,849 行，代价是多一层框架依赖与需要理解它的 interrupt 语义（节点在 resume 时从头重跑，因此节点体必须幂等）。

**工具失败不重试**：重试交给模型（换参数/换路径），框架层硬重试会把"参数写错"放大成 2 倍下游压力并掩盖真实错误。

**已知边界**：
1. 单进程订阅：多实例需换 Redis pub/sub（PG 回放已保证正确性，延迟上限 2s）；
2. 无端到端效果评测：只有召回夹具与编排压测，任务成功率未量化；
3. 工具是演示数据源；
4. 未做 MCP、多 Agent、流式中断工具；
5. token 计数是估算（CJK 1 字 ≈ 1 token），不是供应商返回的真实 usage。
