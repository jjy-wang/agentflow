# AGENT —— Agent 执行引擎设计

## ReAct 流程

`ReActLoop` 实现 Thought → Action → Observation 循环，单 run 上限 12 步（`agentflow.agent.max-steps`）：

1. **组装上下文**：`ContextBuilder` 按 token 预算缝出 prompt（见"上下文预算"）。
2. **调用模型**：`LlmInvoker` 走配额预扣 → 舱壁信号量 → 流式调用，`llm.delta` 事件实时外推。
3. **解析输出**：模型输出为纯文本则作为候选最终答案；为工具调用（`tool_call`）则进入 Action。
4. **执行工具**：`ToolExecutor` 依次做 JSON Schema 参数校验 → 白名单校验 → 幂等检查 → 超时执行。参数不合法、工具不存在、执行异常都把截断后的错误信息作为 Observation 以 `role=tool` 回灌，由模型自行决定下一步（改参数、换工具或直接作答）。框架层**不做工具级重试**：参数类型错这类确定性失败重试只会放大下游压力，且掩盖真实错误；同一 `(工具, 参数)` 连续第 2 次出现即被 `LoopGuard#checkRepeat` 的重复指纹闸判定为原地打转并终止。
5. **循环守卫**：每步结束过 `LoopGuard` 五道闸（见"断点续跑"前小节），通过则进入下一步，否则终止并给出终止原因。
6. **收敛**：模型连续一轮无工具调用即输出最终答案，状态机转 `SUCCEEDED`。

`PlanExecuteLoop` 面向复杂任务：第一步让模型输出结构化计划（JSON mode，校验失败带错误信息回灌重试），随后按计划逐步执行，避免每步重新全量推理；计划落 `state_json`，续跑时从计划断点继续。

## 结构化输出回灌重试

模型偶发吐出不符合输出协议的内容（典型是 tool_calls 的 `function.arguments` 为截断/未闭合的半截 JSON），旧行为是 `ToolExecutor` 解析抛错直接判 run 失败。现改为协议自愈：

1. **校验**：每轮输出聚合后先过 `OutputProtocolGuard`。协议约定：assistant 输出要么纯文本最终答复，要么一个或多个 tool_calls 且每个 `arguments` 必须是合法 JSON 对象。
2. **回灌**：校验失败不判死。违规输出仅以纯文本留档（不落 tool_calls，避免上下文配对污染），把"格式错误 + 协议说明"作为一条 `role=system` 反馈消息回灌上下文，递归进入下一步让模型重新输出。
3. **上限**：单 run 最多回灌 2 次，第 3 次违规以 `PROTOCOL_INVALID` 判失败。重试走 `loop()` 入口，`nextStep()` 正常计数，回灌天然计入 LoopGuard 步数预算，不会绕过五道闸死循环。
4. **可观测**：每次回灌发一条 `step.started` 事件（`kind=PROTOCOL_RETRY`，附 retry 序号）；次数以日志记录（`结构化输出协议违规，回灌重试 runId=... retry=...`）。

## 工具协议

- **声明**：工具用 `@Tool` / `@ToolParam` 注解声明在 Spring Bean 方法上（见 `tools/AssetTools`、`VulnTools`、`ReportTools`、`AssetAdminTools`），`ToolRegistry` 启动期扫描注册。
- **Schema**：`SchemaGenerator` 从方法签名与注解生成 JSON Schema，随请求下发给模型，使模型按契约出参。
- **校验**：入参先过 networknt json-schema-validator，幻觉参数（类型错、缺必填、多字段）在进业务前被拦掉。
- **白名单**：只允许已注册工具；模型幻觉出不存在的工具名，返回"工具不存在"作为 Observation 回灌。
- **幂等**：每次工具执行以 `(run_id, tool_call_id)` 唯一约束写入 `tool_invocation`，重复调用 `ON CONFLICT DO NOTHING` 直接返回首次结果，断点续跑不会重复执行。
- **审批**：`riskLevel=HIGH` 的工具（如 `asset_delete`）执行前挂起，run 转 `WAITING_APPROVAL`，审批通过/拒绝后经 `ApprovalService` 恢复或终止。
- **超时**：每个工具带超时预算，超时按失败回灌并计入 `tool.call.duration{code=timeout}`。

内置 7 个工具：`asset_search`、`asset_detail`、`vuln_search`、`report_generate`、`asset_delete`（高风险）、`memory_recall`、`memory_write`。

## 同轮工具调用有界并行

模型一轮可能给出多个相互独立的工具调用（如同时查资产与漏洞）。旧实现 `Flux.concat` 串行执行，一轮 3 个 1 秒的工具就要 3 秒，与"高并发 Agent 运行时"的定位不符。现改为有界并行：

- **为什么能并行**：工具是远程/DB 查询，彼此无共享可变状态；真正需要串行的是"事件顺序"和"上下文写入顺序"，而不是执行本身。
- **有界**：`agentflow.tool.parallel.enabled`（默认 true）+ `agentflow.tool.parallel.max-concurrency`（默认 4），实现为 `Flux.fromIterable(monos).flatMap(m -> m, maxConcurrency)`。在途工具数不超过上限，避免一轮 20 个工具把连接池与下游打满。关闭开关后退回 `Flux.concat`，保留旧串行语义可回退。
- **顺序保证**：
  1. 所有 `tool.call` 事件在开跑前按模型给出的原始顺序先发完，前端可以先渲染全部调用占位；
  2. `tool.result` 按实际完成顺序发送，前端用 `callId` 关联，允许乱序；
  3. 每个执行结果与原始下标绑定，整轮结束后按原始顺序排序再写入上下文，模型看到的 `role=tool` 消息顺序始终稳定，复现性不因调度抖动而改变。
- **失败降级**：单个工具异常转为一条失败结果（`error` 文本 + 错误码）回灌，模型据此自我纠正；只有本轮全部调用失败才以 `TOOL_ALL_FAILED` 向上抛错，避免把"部分可用"误判为整轮失败。
- **并发安全**：重复调用检测在并行前顺序预检；`RunContext.incToolCall()` 改 `AtomicInteger`，指纹表改 `ConcurrentHashMap.merge`，`emit` 加锁串行化，保证并发下计数不丢、重复检测不漏、SSE seq 单调。

对应测试：`ReActLoopParallelToolsTest`（乱序完成/顺序组装/单点失败/全部失败/并发上限/关闭并行）、`LoopGuardTest`（并发重复检测与计数）。

## 长期记忆闭环（RAG）

长期记忆不再只是"写好了没人调用"的基础设施，而是两条真实入口：

1. **工具自主召回/写入**：`memory_recall(query, topK=5)` 转向量后走 `VectorMemory` 召回并按相似度返回；`memory_write(content, tags)` 经 `EmbeddingService`（先查 `EmbeddingCache`）落 pgvector 并做哈希去重。工具通过 `@Tool` 由 `ToolRegistry` 统一注册，授权仍走既有 `t_tool_grant` 机制，不写死。租户来自 `RunContext` 框架注入，不作为模型可见参数，避免模型伪造租户读写他人记忆。
2. **预检索注入**：每轮 run 开跑前用最后一条 user 消息召回 Top-K（`agentflow.agent.memory-pre-retrieval.enabled/top-k`），拼成 system prompt 的独立小节。召回异常一律降级为"无记忆"继续执行，向量库故障不影响 run 成功。
3. **线程模型**：`VectorMemory` 是阻塞 JDBC，内部已 `subscribeOn(boundedElastic)`；工具 handler 本身也由 `ToolExecutor` 调度到 boundedElastic，事件循环不被阻塞。

对应测试：`MemoryToolsTest`（空记忆/命中）、`ReActLoopMemoryTest`（注入命中/召回失败降级）。

## 上下文预算

上下文不是越大越好，而是按预算缝出来的。`agentflow.agent.default-token-budget=32000`，分配比例：

| 区段 | 比例 | 说明 |
|---|---|---|
| system | 0.10 | 系统提示，顺序固定以命中供应商前缀缓存 |
| tools | 0.15 | 工具 Schema 定义 |
| history | 0.45 | 历史消息 + 记忆召回结果 |
| output | 0.30 | 预留给本轮输出（`maxTokens`） |

裁剪策略按 token 不按条数：一条工具返回可能 5000 token，按条数裁会爆窗。流程：整轮滑窗裁剪最老轮次 → 仍超预算 90%（`compressor-trigger-ratio`）触发 `ContextCompressor` 摘要压缩（摘要上限 500 token）→ 关键事实（计划、工具结果）落结构化字段，不依赖自然语言摘要保真。单步另有 `maxTokens` 与全局 `token_budget` 双层防 token 爆炸。

## 记忆

- **短期记忆**：`SessionMemory` 维护 session / message / run 三层模型，会话是逻辑概念，run 是一次执行；历史按轮次入库供滑窗取用。
- **长期记忆**：`VectorMemory` 基于 pgvector（HNSW 索引）做召回，余弦相似度阈值 0.75（`recall-threshold`），Top-K 5 条（`recall-top-k`），并按时效衰减（`weight-lambda=0.01`）加权；写入侧做哈希去重，embedding 经 `EmbeddingCache` 缓存，同会话并发首包用 `SingleFlight` 防击穿。
- **摘要**：`Summarizer` 负责超长历史压缩，摘要本身限 500 token，避免摘要反向撑爆预算。

## 断点续跑

run 全量状态（当前步骤、计划、已执行工具、累计 token）持久化在 `state_json`；执行实例持有 60 秒租约（`agentflow.run.lease-seconds`）并周期性续期。实例宕机后租约过期，`RunRecoveryJob`（每 5 秒一批，批量 50）用 `SELECT ... FOR UPDATE SKIP LOCKED` 抢占到期 run，从 `state_json` 恢复现场继续执行。LLM 调用本身不能续传，只能整步重发，因此单步成本受控、工具必须幂等——这正是 `(run_id, tool_call_id)` 唯一约束存在的原因。

**LoopGuard 五道闸**（防死循环）：

| 闸 | 阈值 | 触发行为 |
|---|---|---|
| 最大步数 | 12 | 终止，输出"已达最大步数" |
| 工具调用总数 | 8 | 终止 |
| 墙钟超时 | 120s | 终止，run 转 `TIMEOUT` |
| token 预算 | 32k | 终止，避免单 run 无限消耗 |
| 重复调用指纹 | 连续 2 次相同 | 对 `(工具, 参数)` 做哈希，连续相同即终止 |

## 能力对照表

| # | 能力 | 实现要点 |
|---|---|---|
| A1 | ReAct 循环 | Thought→Action→Observation，上限 12 步；工具报错回灌自我纠正 |
| A2 | Plan-Execute | 先出结构化计划再逐步执行，计划落 `state_json` |
| A3 | 工具调用 | JSON Schema 校验 + 白名单 + 超时 + `(run_id, tool_call_id)` 幂等 |
| A4 | 上下文工程 | token 预算分配 + 整轮裁剪 + 超阈值摘要（500 token 上限） |
| A5 | 长期记忆 | pgvector HNSW 召回 + 时效衰减 + 哈希去重；`memory_recall`/`memory_write` 工具自主读写 + 开跑前预检索注入 |
| A6 | 流式输出 | SSE 逐 token，TTFT 单独埋点 |
| A7 | 断线续传 | `Last-Event-ID` + PG 事件表（`(run_id, seq)` 唯一）为主、Redis 热备（500 条 / 30 分钟）兜底回放 |
| A8 | 中断恢复 | 状态机 + 60 秒租约 + `SKIP LOCKED` 抢占 + 断点续跑 |
| A9 | 人工审批 | 高风险工具挂起，审批后恢复/终止 |
| A10 | 结构化输出 | JSON mode + 校验失败带错误信息回灌重试 |
| A11 | 多轮会话 | session / message / run 三层模型 |
| A12 | 取消传播 | 客户端断开 → 级联取消，回收模型连接、信号量、配额预扣 |
| A13 | 工具级并行 | 同轮工具调用有界并行（默认 4），事件乱序、上下文顺序可复现，单点失败降级 |
| A14 | MCP 工具接入 | 启动期 `initialize` + `tools/list` 拉取远端工具并动态注册，复用 schema 校验、授权、幂等与审批；默认关闭，单 Server ≤ 50 个工具 |
| A15 | query 入口治理 | 零宽字符清理 + 空白压缩 + 按 code point 限长，持久化 / embedding / prompt 共用同一份文本；规则化意图识别零额外模型调用 |

## 设计取舍与边界

**为什么是单 Agent，而不是多 Agent 编排。** 多 Agent 的收益在角色分工，代价是上下文在 Agent 间复制、延迟与失败面成倍放大、成本无法归因到具体步骤。当前场景（资产查询、漏洞检索、报告生成）的工具数量与任务深度不足以支撑角色隔离，因此把复杂度投入到单 Agent 的可控性上：五道闸约束边界、协议守卫自愈输出、断点续跑兜住进程故障。多 Agent 是"任务确实需要不同角色持有不同上下文"时的解法，不是默认解法。

**ReAct 与 Plan-Execute 的选择依据。** 步骤少、下一步强依赖上一步结果（先查资产再查其漏洞）走 ReAct；子任务可预先枚举、执行期不需要重新规划（为 N 个资产生成报告）走 Plan-Execute，避免每步重复全量推理、也便于把计划写入 `state_json` 断点续跑。默认 ReAct，由调用方按场景指定，不做自动切换——自动切换本身会引入一次额外的规划调用与判定错误。

**重复指纹只判"连续相同"。** 判据是 `(工具, 参数)` 连续 2 次一致，而非全局去重：同一工具不同参数（翻页、换 IP、换资产）是合法行为，全局去重会误杀正常重试路径。这也解释了为什么工具失败交给模型判断而不是框架硬重试——框架无法区分"参数写错"与"下游抖动"。

**工具失败不重试的代价。** 下游瞬时抖动时，模型可能消耗一步重新发起同一调用；换来的是确定性失败不会被打成 2 倍流量，且错误原样暴露给模型与日志，而不是被重试掩盖。若后续要接真实下游，重试应下沉到 HTTP 客户端层并按幂等键去重，而不是放在编排层。

**已知边界（面试如实说）。**
1. LLM 调用不可续传，宕机恢复只能整步重发，因此单步成本受控、工具必须幂等——`(run_id, tool_call_id)` 唯一约束正是为此存在。
2. 没有端到端 Agent 效果评测：只有检索链路的离线夹具与并发压测，任务成功率、答案质量未量化。
3. MCP 仅实现 streamable HTTP，未覆盖 stdio 与旧版 SSE 传输。
4. 召回为单路向量 + 关键词字面兜底，未引入 rerank 模型；阈值 0.75 偏保守，宁可少召回也不放大噪声。
5. 审批超时（默认 30 分钟）由既有恢复任务对账收敛，没有独立调度器；超时判定精度受批次间隔影响。
