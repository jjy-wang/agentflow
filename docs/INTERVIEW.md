# INTERVIEW —— 高频追问与答题脚本

> 用法：每条都是「面试官会怎么问 → 30 秒怎么答 → 拿什么代码证明 → 被追问时怎么接」。
> 所有数字都有可复现来源；没有实测支撑的点，本文档明确标注为"未做"，不要临场编。

---

## Q1. 用户 query 你们是怎么理解的？做了改写吗？

**30 秒回答**

没有做 query 改写，这是权衡后的选择，不是漏做。改写要额外一次 LLM 调用，P99 会多 0.8–1.2 秒、成本翻倍，而收益高度依赖场景；我们优先把预算花在"执行可靠性"上。我们做的是 query 的工程化处理：入口归一化 → 向量预检索注入 → 上下文按预算压缩 → 输出不合规时回灌重试。

**代码证据**

| 环节 | 位置 |
|---|---|
| 预检索注入（query → embedding → pgvector → 渲染进 system prompt） | `memory/MemoryRetrievalService.java` |
| 上下文压缩（滑窗 + 摘要） | `agent/ContextCompressor.java`、`docs/adr/0004-滑窗与摘要压缩.md` |
| 输出协议纠偏（结构化输出不合规回灌重试） | `agent/OutputProtocolGuard.java` |
| 四道闸（重复调用 / 无进展 / 预算耗尽） | `agent/LoopGuard.java` |
| prompt 前缀稳定与指纹 | `prompts/PromptAssembler.java`、`prompts/PromptPrefixMeter.java` |

**如果追问"那要你加改写，你怎么加"**

按收益分三层，且必须带开关和降级：

1. **先判定要不要改**：首轮召回最高相似度 < 阈值（当前 0.75）才触发改写，命中率高的问题直接走缓存，避免每次都付一次模型调用。
2. **改写策略**：多查询扩展（一条 query 生成 3 条子查询）或 HyDE（先生成假设答案再检索），二选一，用离线夹具评估后再上线。
3. **必须可回滚**：改写结果与原始 query 的召回做并集去重，改写失败（超时/空结果）自动退回原始 query。

**边界**：我没有线上 A/B 数据证明改写能提升多少，所以只说方案，不报数字。

---

## Q2. 检索做了什么优化？优化后提升了多少？

**30 秒回答**

原来召回是"SQL 直接 `LIMIT topK` → 阈值过滤 → 相似度排序"。这里有个隐蔽的召回损失：候选窗口就等于 topK，阈值过滤掉几条，召回名额就少几条，而加权/时效重排也只能在窗口内动，窗口外的相关记忆永远进不来。

改法是把候选窗口放大到 `topK × 3`，过滤 + 时效衰减重排之后再截断回 topK。离线夹具上 **Recall@5 从 0.80 提升到 1.00，Precision@5 从 0.32 提升到 0.40**，返回条数仍然严格 ≤ topK，不多占上下文预算。

**代码证据**

| 内容 | 位置 |
|---|---|
| 窗口放大 + 截断 | `memory/VectorMemory.java`（`recall` + `rankAndFilter`） |
| 可配置倍数 | `config/AgentFlowProperties.java` 中 `memory.candidateMultiplier = 3` |
| 评估夹具 | `src/test/java/cn/com/agentflow/memory/MemoryRecallStrategyEvalTest.java` |

**复现命令**

```bash
mvn test -Dtest=MemoryRecallStrategyEvalTest
# 召回策略评估（10 个查询，标注相关项 20 个，topK=5，阈值=0.75）
# 旧策略（窗口=topK）      Recall@5=0.80  Precision@5=0.32
# 新策略（窗口=topK×3）   Recall@5=1.00  Precision@5=0.40
```

**必须主动说清的口径**（不说就是给自己挖坑）

- 这是**离线夹具**：10 个查询 × 10 条候选、20 个标注相关项、确定性合成数据，不依赖 embedding 服务和数据库。
- 它衡量的是**两种排序策略的相对差异**，不是线上绝对效果，也不是线上 A/B。
- 真实数据图里，旧策略丢召回的原因是"相关项落在第 6 名之后"——这正是把窗口卡在 topK 的必然结果。

**其他已落地的检索治理**

- `content_hash` + `(tenant_id, content_hash)` 唯一约束做写入去重，重复记忆不会污染候选集。
- 余弦相似度阈值 0.75：宁可少召回也不塞噪声，这是**取舍**，面试官问"阈值怎么定的"就答这个。
- 时效衰减 `score = similarity × weight × exp(-λ × 天数)`：陈旧但高相似的记忆自动下沉。
- 全链路降级：embedding 超时、维度不符、向量库异常一律降级为"无记忆"，绝不让召回故障拖垮 run。

**没做的**：没有 rerank 模型、没有混合检索（BM25 + 向量）、没有线上召回率监控。追问就直说，并给出下一步排序。

---

## Q3. 支持 MCP 吗？

**30 秒回答**

当前**没有接入 MCP**，工具层是自研的 `Tool` 抽象。这不是能力缺口，而是治理顺序：MCP 解决的是"工具怎么发现和调用"，真正难的是"调用前后怎么管"——schema 校验、租户授权、幂等、审批、审计、超时。我们先把治理层做完了，MCP 只需要作为一层适配接进来。

**现有工具治理（接 MCP 时要复用的部分）**

| 能力 | 位置 |
|---|---|
| 工具注册（启动扫描 `@Tool`，按租户授权过滤，60 秒 Caffeine 缓存） | `tool/ToolRegistry.java` |
| 统一执行入口（参数 schema 校验、超时、幂等） | `tool/ToolExecutor.java`、`tool/ToolInvocationStore.java` |
| 二级幂等 `(runId, toolCallId)` | `tool/ToolExecutor.java` |
| 风险分级与人工审批 | `agent/ReActLoop.java`、`run/ApprovalService.java` |
| 输出脱敏与注入防护 | `audit/SensitiveMasker.java`、`guard/PromptInjectionGuard.java` |

**如果追问"让你接，怎么接"**

1. 加 `McpToolSource`：启动时对配置的 MCP Server 发 `tools/list`，把每个工具转成现有 `ToolMeta`（name / description / JSON Schema），注册进 `ToolRegistry`。
2. 调用侧不改治理：`tools/call` 的结果包装成同一个 `ToolResult`，仍然走 `ToolExecutor`，因此幂等、审计、审批、超时全部自动继承。
3. 传输层支持 stdio（本地进程）和 streamable HTTP（远端），统一加连接超时、单次调用超时、结果大小上限。
4. 信任边界：远端工具默认不授权，必须显式加白名单；返回内容进 `PromptInjectionGuard` 再进上下文。
5. 风险分级：MCP 工具默认按"中风险"处理，写操作要求审批。

**边界**：以上是设计，代码尚未落地，不要说"已支持 MCP"。

---

## Q4. 高并发下怎么保证不被打崩？

**30 秒回答**

压测先暴露了一个真实故障：20 并发下 81% 请求报 `NO_MODEL_AVAILABLE`。根因是本地令牌桶按 `prompt + maxTokens` 预扣，但结算只退了 Redis、没退本地桶，桶只出不进，很快就空。补上 `refund` 归还路径，并引入配额 Saga（INIT → RESERVED → SETTLED / REFUNDED）做对账补偿。同场景复测 200/200 成功，失败率 81% → 0%，成功吞吐 2.9 → 5.59 runs/s。

**代码证据**：`quota/QuotaService.java`、`quota/LocalRateLimiter.java`、`quota/QuotaReservationLedger.java`、`quota/QuotaReconciliationJob.java`

**如果追问"除了修 bug，还有什么隔离手段"**

- AIMD 自适应舱壁（`quota/ModelBulkhead.java`）：失败率升高就缩并发，恢复后缓慢加回。
- 模型 fallback 链 + 熔断半开（CLOSED / OPEN / HALF_OPEN）：主模型熔断期间直接切备用，不把请求堵在健康检查上。
- SSE 慢消费者隔离：`DROP_OLDEST` + `stream.lagged` 事件 + 回放兜底，慢连接被主动断开，不阻塞生产端。
- run / step 两级超时预算，deadline 沿调用链下传，避免"外层超时了内层还在跑"。

**边界**：5.59 runs/s 是单实例、本地 Docker、mock 模型，不是集群吞吐。

---

## Q5. 怎么保证工具只执行一次？

**30 秒回答**

两层。请求层用 `Idempotency-Key + Redis 状态机 + Lua CAS`，重复提交直接 409，不会重复建 run；执行层用 `(runId, toolCallId)` 做二级幂等，崩溃重放时同一个 toolCall 只会真正执行一次。

**代码证据**：`idempotency/IdempotencyWebFilter.java`、`idempotency/RedisIdempotencyStore.java`、`tool/ToolInvocationStore.java`

**如果追问"为什么 Lua"**：读-改-写必须原子，否则两个并发请求会同时看到"未处理"。Redis 单线程执行 Lua 脚本，天然是 CAS。

---

## Q6. 客户端断线了，任务还在跑吗？重连能看到历史吗？

**30 秒回答**

在跑，而且重连能补历史。每个事件带单调递增序号，客户端带 `Last-Event-ID` 重连，服务端从该序号之后回放；生产端不因为某个连接慢而阻塞，慢消费者触发 `DROP_OLDEST` 并收到 `stream.lagged` 信号，由回放兜底补齐。

**代码证据**：`stream/RunEventBus.java`、`stream/EventReplayStore.java`、`stream/SseConnectionRegistry.java`、`stream/EventType.java`

---

## Q7. 审批挂起的时候，线程和租约怎么处理？

**30 秒回答**

挂起时释放 run 租约、不占线程，状态落 `state_json` 快照；审批通过后用 CAS 抢占 `PENDING → RUNNING`，从快照恢复进度和事件序号继续跑，续跑事件序号接续快照，避免主键冲突丢事件。

**代码证据**：`run/RunService.java`（`resumeAfterApproval` / `rejectAfterApproval`）、`agent/RunContext.java`、`agent/ReActLoop.java`

**踩过的坑（可以主动讲，显得真实）**

- 挂起被当成失败处理：`StepOutcome` 一开始没有区分"挂起"和"失败"，续跑逻辑走不到。
- `ChatMessage` 的派生 getter 被 Jackson 序列化进 `state_json`，回读时找不到构造参数，审批续跑直接报 `Unrecognized field`。加 `@JsonIgnore` 修复。

---

## Q8. 为什么用 WebFlux 而不是 Spring MVC + 虚拟线程？

**30 秒回答**

这个系统的核心负载是"长时间挂起的 I/O"：模型流式输出、SSE 长连接、工具调用。WebFlux 用少量事件循环线程扛住大量并发连接，内存和线程调度成本都可控。MVC + 虚拟线程也能解决阻塞问题，但流式背压和事件总线还是要自己写，收益不明显。

**代码证据**：`docs/adr/0001-WebFlux而非MVC加虚拟线程.md`

---

## 面试红线（不要说的话）

| 不要说 | 原因 |
|---|---|
| "支撑百万 QPS / 高可用多活" | 没有集群实测，一问就露 |
| "检索准确率提升 25%" | 只有离线夹具的相对差异，没有线上 A/B |
| "已支持 MCP" | 代码里没有，追问细节必翻车 |
| "覆盖率 90%" | 只有 209 个用例，没有覆盖率结论就不要报 |
| "用了 pgvector 所以比专用向量库快" | 没做过对比压测 |

## 一页速查

| 问题 | 一句话答案 | 硬数字 |
|---|---|---|
| query 理解 | 不做改写，做工程化处理 | 无 |
| 检索优化 | 候选窗口 topK → topK×3 | Recall@5 0.80 → 1.00 |
| MCP | 未接入，治理层已就绪 | 无 |
| 并发雪崩 | 令牌桶只扣不退，补 refund | 失败率 81% → 0% |
| 幂等 | Redis 状态机 + Lua CAS + 工具二级幂等 | 重复请求 409 |
| 断线 | Last-Event-ID 回放 + 慢消费者隔离 | — |
| 审批 | 挂起释放租约，快照续跑 | 副作用 0 → 1 次 |
