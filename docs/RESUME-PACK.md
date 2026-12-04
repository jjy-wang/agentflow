# 简历改写素材包（可直接粘贴给 AI）

> 用法：把本文件整份交给简历改写工具。它包含项目事实、可用数字、bullet 池、岗位映射和禁止表述。
> **硬约束：只能使用第 3 节的数字；不得自行创造、换算或夸大。**

---

## 0. 给改写 AI 的指令

1. 只使用第 3 节"事实白名单"中的数字，**不得新增数字**，也不要把绝对数换算成"提升 X%"（除非白名单已给）。
2. 每条 bullet 不超过 2 行，动词开头，结构为「解决什么问题 → 做了什么 → 结果（数字）」。
3. 一页简历最多 4 条。**默认以 Agent 方向为主**：输出 A 组 4 条；只有明确投纯后端/中间件岗时，才改用 B 组，C 组最多补 1 条。
4. 不得出现第 7 节的任何表述；不确定的地方写"未量化"，不要补数字。
5. 不要写"负责/参与"，写"设计/实现/定位/修复"。

---

## 1. 一句话定位（三选一）

- **Agent 方向**：面向长任务的企业级 Agent 运行时，解决模型不可控、任务不可恢复、高风险操作不可放行这三类问题。
- **后端方向**：高并发 Agent 执行平台，用 WebFlux + Redis + 消息队列承载流式长任务，重点解决限流、幂等、断点续跑。
- **中性版**：可恢复、可限流、可审批、可观测的 Agent 运行时平台。

---

## 2. 项目卡片

| 项 | 内容 |
|---|---|
| 项目名 | AgentFlow —— 企业级 Agent 运行时平台 |
| 性质 | 个人项目（独立设计与实现） |
| 技术栈 | Java 17、Spring Boot 3.2、WebFlux、PostgreSQL 16 + pgvector、Redis 7、RabbitMQ、MyBatis-Plus、Resilience4j、Micrometer/OpenTelemetry、Testcontainers、Docker Compose、k6 |
| 模块 | api / run / agent / tool / llm / quota / stream / memory / audit / guard / idempotency / mcp / query |
| 质量 | 209 个自动化测试全绿（含 Testcontainers 集成测试）、GitHub Actions CI |
| 代码规模 | 主代码 149 个文件 / 9,054 行；测试 43 个文件 / 4,390 行 |
| 解决的问题 | ① 长任务断线/重启即丢 ② 高并发下模型限流雪崩 ③ 高风险工具无法人工放行 |

---

## 3. 事实白名单（数字 + 口径）

| 指标 | 数值 | 测量方式 / 口径 | 简历可写 |
|---|---|---|---|
| 自动化测试 | **209 个全绿** | `mvn test`，含 Testcontainers 起真实 PG/Redis/RabbitMQ | ✅ |
| 并发失败率 | **81% → 0%** | 同一场景、同机、20 并发 × 10 轮，修复前后对比 | ✅ |
| 成功请求 | **200/200** | 同上 | ✅ |
| 吞吐 | **2.9 → 5.59 runs/s** | 单实例、本地 Docker、mock 模型 | ✅（必须带"单实例"） |
| 延迟 | **P50/P95/P99 = 3045 / 3076 / 3091 ms** | 200 请求 | ✅ |
| 应用侧增量 | **约 60 ms** | 单请求下界 3.03s（mock 固定输出）对比 P99 | ✅ |
| 资源 | **堆上限 512 MB，0 OOM** | 压测全程 `-Xmx512m` | ✅ |
| 召回优化 | **Recall@5 0.80 → 1.00；Precision@5 0.32 → 0.40** | 离线夹具：10 查询 × 10 候选，标注 20 个相关项；**不是线上 A/B** | ✅（必须写"离线夹具"） |
| 循环防护 | **5 道闸** | 步数 12 / 工具 8 / 墙钟 120s / token 32k / 重复指纹 2 次 | ✅ |
| 可观测性 | 12 个指标、5 条 SLO、5 条告警 | `metric/AgentMetrics.java`、`docs/SLO.md`、`docs/RUNBOOK.md` | ✅ |
| 压测脚本 | 6 个 k6 场景 | `loadtest/` | ✅（"脚本"已就绪，不代表全部跑过） |
| 审批超时 | 30 分钟 | `agentflow.approval.timeout` | ✅ |
| MCP 上限 | 单 Server ≤ 50 个工具 | 默认关闭 | ✅ |
| 代码规模 | 主代码 9,054 行 / 149 文件；测试 4,390 行 / 43 文件 | 本地统计 | 可写，但不是亮点，优先用结果数字 |

**未量化、不可写数字的项**：GC 次数/Pause、端到端任务成功率、线上召回率、成本下降比例、多实例吞吐、1 万 SSE 长连接（脚本有，未跑出结果）。

---

## 4. Bullet 池

**默认组合（Agent 岗）**：A1 可控性 + A3 记忆检索 + A4 二次确认 + B1 限流雪崩。
四条覆盖"Agent 能不能跑稳、记得住、放得行、扛得住"，且每条都带数字。

### A 组：Agent / LLM 应用方向（默认使用）

**A1（可控性）**
解决 Agent 多步执行易死循环、成本不可控：实现 ReAct / Plan-Execute 双模式编排，用"最大步数 12 + 工具调用 8 次 + 墙钟 120s + token 预算 32k + 重复调用指纹"五道闸约束单 run 边界；模型输出非法 JSON 时不判失败，而是回灌协议说明自愈，单 run 限 2 次且计入步数预算，避免无限重试。

**A2（上下文工程）**
设计上下文预算分配（system 0.10 / tools 0.15 / history 0.45 / output 0.30），历史占用超 90% 触发摘要压缩，最近一轮原样保留以保证 tool_call 与 tool_result 配对不被截断；prompt 按"稳定前缀 + 动态段"拼装，指纹只覆盖稳定前缀，动态内容变化不影响前缀缓存复用。

**A3（长期记忆 / 检索）**
实现 pgvector 长期记忆链路：写入按 content_hash 去重，召回用"相似度阈值 0.75 + 时效衰减重排 + 候选窗口 topK×3"；定位到"候选窗口等于 topK 时阈值过滤会吃掉召回名额"，改为放大窗口后再截断，离线夹具上 Recall@5 0.80 → 1.00、Precision@5 0.32 → 0.40，返回条数仍严格 ≤ topK。

**A4（HITL 二次确认）**
实现高风险工具人工确认：按风险等级整轮预判，命中即挂起（释放租约、不占线程）并落 state_json 快照；审批通过后按快照补执行而非重新生成参数，重复审批用审批单 + run 双层 CAS 保证只生效一次；实测挂起期间副作用为 0，approve 后工具恰好执行一次。

**A5（MCP）**
解决外部工具接入要重写执行链路的问题：实现 MCP 工具接入，启动时 `initialize + tools/list` 拉取远端工具，转成统一 ToolMeta 注册进 ToolRegistry，调用复用原有执行器，因此 schema 校验、租户授权、`(runId, toolCallId)` 幂等、高风险审批全部继承；默认关闭，远端不可用只告警不阻断启动。

**A6（query 理解）**
解决脏输入导致持久化、embedding、prompt 三处文本不一致：在入口统一清理零宽/不可见字符、压缩空白、按 code point 限长；规则化意图与关键词抽取零额外模型调用，向量召回为空时用关键词做字面兜底，避免一条记忆都召不回。

### B 组：Java 后端 / 高并发方向

**B1（限流雪崩）**
压测发现 20 并发下 81% 请求报 NO_MODEL_AVAILABLE，定位为本地令牌桶按 prompt+maxTokens 预扣、结算只退 Redis 未退本地桶，桶只出不进；补齐 refund 归还路径并引入配额 Saga（INIT→RESERVED→SETTLED/REFUNDED）做对账补偿，同场景复测 200/200 成功、失败率 81%→0%、吞吐 2.9→5.59 runs/s。

**B2（断线续传 / 超时预算）**
设计 run/step 两级超时预算并把 deadline 沿调用链下传；SSE 事件带单调递增序号，重连带 Last-Event-ID 回放，慢消费者按 DROP_OLDEST 隔离并下发 stream.lagged 信号，不阻塞生产端。200 请求实测 P50/P95/P99 = 3045/3076/3091 ms，P99 仅比单请求下界高约 60 ms，应用侧无排队放大。

**B3（幂等）**
实现两级幂等：请求层 Idempotency-Key + Redis 状态机 + Lua CAS，重复提交返回 409 且不重复建单；执行层以 (runId, toolCallId) 为唯一键，保证崩溃重放时工具恰好执行一次。

**B4（分布式恢复）**
run 状态与上下文落 state_json，实例持 60s 租约；宕机后由恢复任务用 SELECT ... FOR UPDATE SKIP LOCKED 抢占过期 run 并从快照续跑，多实例不会抢同一条。

**B5（隔离与降级）**
实现 AIMD 自适应舱壁与模型 fallback 链 + 熔断半开（CLOSED/OPEN/HALF_OPEN）；embedding、MCP、记忆召回任一异常均降级为主链路可继续，故障不扩散。

### C 组：工程质量 / 可观测

**C1** 按 OpenTelemetry GenAI 语义约定落地 invoke_agent → chat → execute_tool 三级 span，异步链路用显式 parent context 而非 ThreadLocal，跨线程仍能正确成链。

**C2** 209 个测试全绿，Testcontainers 拉起真实中间件做集成测试；补 ApplicationContextRunner 装配测试，修复"207 个单测全绿但应用起不来"的双构造器注入问题。

**C3** 实现审计哈希链（prev_hash 链式落库）+ 逐条重算校验，可定位首个被篡改行；工具结果回灌前做敏感字段脱敏与 prompt 注入检测。

---

## 5. JD 关键词 → 项目对应点

| JD 关键词 | 对应证据 |
|---|---|
| ReAct / Agent 编排 | `agent/ReActLoop.java`、`PlanExecuteLoop.java` |
| Function Calling / 工具调用 | `tool/ToolExecutor.java`（Schema 校验 + 幂等 + 审批） |
| MCP | `mcp/McpClient.java`、`McpToolRegistrar.java` |
| HITL / 人工审批 | `run/ApprovalService.java`、`RunService#resumeAfterApproval` |
| 上下文工程 / 长上下文 | `ContextBuilder`、`ContextCompressor`、`PromptAssembler` |
| RAG / 向量检索 | `memory/VectorMemory.java`（pgvector HNSW、阈值 + 衰减 + 窗口 + 关键词兜底） |
| 流式输出 / SSE | `stream/RunEventBus.java`、`EventReplayStore.java` |
| 高并发 / 限流 | `quota/`（Lua 令牌桶、AIMD 舱壁、熔断、fallback） |
| 幂等 / 一致性 | `idempotency/`、`QuotaReservationLedger` |
| 可观测性 | `telemetry/GenAiTelemetry.java`、`metric/AgentMetrics.java` |
| 安全 | `guard/PromptInjectionGuard.java`、`audit/SensitiveMasker.java` |

---

## 6. 一致性校验问答（改写后自查）

| 问题 | 标准答案 |
|---|---|
| 200 请求是什么场景？ | 20 并发 × 10 轮，单实例，mock 模型 |
| 81% 失败是什么原因？ | 本地令牌桶只扣不退，非模型侧问题 |
| 5.59 runs/s 能说成集群吞吐吗？ | 不能，只能写单实例 |
| Recall@5 提升能说成线上效果吗？ | 不能，是离线夹具上的策略对比 |
| Agent 有没有端到端准确率？ | 没有，未做端到端 eval |
| 有没有做多 Agent？ | 没有，单 Agent + 工具已覆盖 |
| MCP 是生产验证过的吗？ | 不是，只本地联调，默认关闭 |
| 用没用 LangChain4j / Spring AI？ | 没有，自研编排与网关 |

---

## 7. 禁止表述

1. 百万 QPS、千万级并发、高可用多活、微服务集群实测
2. "Agent 任务成功率 95%""准确率提升 X%"（无端到端 eval）
3. "降本 40%""性能提升 300%"（无 baseline 对照实验）
4. "已支持 MCP / 已上线 MCP"（应写"实现 MCP 工具接入，默认关闭"）
5. "GC 优化""Full GC 从 X 降到 Y"（未采集 GC 日志）
6. "线上 A/B 验证"（全是本地夹具与压测）
7. "读过某开源项目源码"等与项目无关的包装

---

## 8. 改写自检清单

- [ ] 每条 bullet 有"问题 + 动作 + 结果"，不是功能罗列
- [ ] 数字与第 3 节完全一致，没有新造
- [ ] 每个数字都带了"单实例 / 离线夹具 / 离线测试"等口径
- [ ] 没有第 7 节的任何表述
- [ ] Agent 岗至少覆盖：可控性、上下文、记忆、HITL、MCP 中的 3 项
- [ ] 后端岗至少覆盖：限流、幂等、断点续跑、可观测中的 3 项
- [ ] 全篇没有"负责""参与""协助"这类弱动词
