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
| 入口归一化（去零宽/不可见字符、压缩空白、按 code point 限长） | `query/QueryNormalizer.java`、`api/AgentController.java#normalizeQuery` |
| 规则化意图 + 关键词抽取（纯 CPU，零额外模型调用） | `query/QueryUnderstandingService.java` |
| 预检索注入（query → embedding → pgvector → 渲染进 system prompt） | `memory/MemoryRetrievalService.java` |
| 上下文压缩（滑窗 + 摘要） | `agent/ContextCompressor.java`、`docs/adr/0004-滑窗与摘要压缩.md` |
| 输出协议纠偏（结构化输出不合规回灌重试） | `agent/OutputProtocolGuard.java` |
| 五道闸（步数 / 工具次数 / 墙钟 / token 预算 / 重复指纹） | `agent/LoopGuard.java` |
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
- 关键词兜底：向量召回为空（全部低于阈值，或 embedding 降级返回空向量）时，用 query 里的关键词做一次 `ILIKE` 字面召回，避免"一条记忆都用不上"；字面命中率作为相似度参与同一套重排（`memory/VectorMemory.java#keywordRecall`）。
- 全链路降级：embedding 超时、维度不符、向量库异常一律降级为"无记忆"，绝不让召回故障拖垮 run。

**没做的**：没有 rerank 模型、没有 BM25、没有线上召回率监控。追问就直说，并给出下一步排序。

---

## Q3. 支持 MCP 吗？

**30 秒回答**

已实现 MCP 客户端接入，但**默认关闭**（`agentflow.mcp.enabled=false`）。做法是把 MCP 当"工具来源"而不是"另一套执行链路"：启动时对配置的 Server 发 `initialize` + `tools/list`，把远端工具转成现有的 `ToolMeta` 注册进 `ToolRegistry`；调用时走原来的 `ToolExecutor`。schema 校验、租户授权、`(runId, toolCallId)` 幂等、高风险审批、审计全部自动继承。

**代码证据**

| 内容 | 位置 |
|---|---|
| JSON-RPC 客户端（initialize / notifications/initialized / tools/list / tools/call） | `mcp/McpClient.java` |
| 启动期拉取并注册（失败只告警，不阻断启动） | `mcp/McpToolRegistrar.java` |
| 动态注册入口（重名、非法名、缺 schema 直接跳过） | `tool/ToolRegistry.java#registerDynamic` |
| 配置 | `agentflow.mcp.*`（见 `application.yml`） |

**为什么默认关闭**：远端 Server 不受我们控制——连不上、一次返回上千个工具、工具名冲突都会影响启动与 prompt 体积。所以关闭时完全不发起网络连接；开启后单个 Server 最多注册 50 个工具，工具名统一加 `mcp_<server>_` 前缀。

**被追问要主动交代的边界**

- 只实现 streamable HTTP + JSON-RPC，**没有实现 stdio 传输**，也不解析 `text/event-stream` 分帧。
- 只接 tools，没做 MCP resources / prompts。
- 没有生产环境的 MCP Server 实测数据，只有本地联调。

**现有工具治理（MCP 复用的就是这套）**

| 能力 | 位置 |
|---|---|
| 工具注册（启动扫描 `@Tool`，按租户授权过滤，60 秒 Caffeine 缓存） | `tool/ToolRegistry.java` |
| 统一执行入口（参数 schema 校验、超时、幂等） | `tool/ToolExecutor.java`、`tool/ToolInvocationStore.java` |
| 二级幂等 `(runId, toolCallId)` | `tool/ToolExecutor.java` |
| 风险分级与人工审批 | `agent/ReActLoop.java`、`run/ApprovalService.java` |
| 输出脱敏与注入防护 | `audit/SensitiveMasker.java`、`guard/PromptInjectionGuard.java` |

**如果追问"远端工具凭什么可信"**

- 远端工具默认**不在任何租户的授权列表里**，必须显式写 `t_tool_grant` 才能被模型看到。
- 远端 `inputSchema` 在本地还会被 `ToolExecutor` 再校验一次，参数幻觉在本地就被拦。
- 风险等级默认 2（中风险），可配置到 3 走人工审批。
- 返回结果按普通工具结果处理，超过上下文预算会被截断，不额外豁免。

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

---

# 第二部分：大厂高频八股 × 本项目证据

> 八股不是背答案，是"能指到自己代码里哪一行"。每题都给了追问方向，答不上来时老实说边界，比硬编强。

## 1. 数据库与索引

**问：你这条 SQL 走什么索引？**

| 查询 | 索引 | 文件 |
|---|---|---|
| 向量召回 `ORDER BY embedding <=> ?` | HNSW `m=16, ef_construction=64` | `V2__pgvector.sql` |
| 按租户取记忆 | `t_memory(tenant_id, created_at DESC)` | 同上 |
| 关键词兜底 `content ILIKE '%kw%'` | `pg_trgm` GIN 索引 | `V8__memory_keyword_index.sql` |
| 抢过期任务 | `t_agent_run(state, lease_until)` + `FOR UPDATE SKIP LOCKED` | `V1__init_schema.sql`、`RunMapper.java` |

**为什么关键词兜底一定要建索引**：`ILIKE '%x%'` 是前后模糊，B-Tree 完全用不上，没索引就是租户内全表扫。数据量一上来，"兜底路径"会变成慢查询，反过来拖垮主链路——这是我自己实现这个功能后立刻补索引的原因。

**追问：HNSW 和 IVFFlat 怎么选？**
HNSW 查询延迟低、召回高，但建索引慢、内存占用大；IVFFlat 建得快、省内存，但要先有数据训练，召回受 `probes` 影响。我们是"单租户记忆量不大、但要求低延迟"，选 HNSW。`m=16` 是默认起点：m 越大召回越高、内存越大。

**追问：为什么迁移里不用 `CREATE INDEX CONCURRENTLY`？**
Flyway 迁移在事务里跑，`CONCURRENTLY` 不能进事务；另外有 idle-in-transaction 连接时会被卡住。这条在 `V4__indexes.sql` 顶部有注释，属于踩过的坑。

**追问：索引失效的常见情况？**
左模糊 `%x`、列上套函数、隐式类型转换（`tenant_id::text = ?`）、区分度太低。

## 2. 事务与一致性

**问：你的 run 状态机怎么保证并发安全？为什么很少用 `@Transactional`？**

状态迁移全部是**条件 UPDATE（CAS）**，例如：

```sql
UPDATE t_agent_run SET state='RUNNING' WHERE run_id=? AND state='PENDING'
```

影响行数为 1 才算抢到，为 0 说明别人已经推进过。这样不需要长事务，也不需要在应用层加锁。

**为什么不用长事务**：一次 run 要几十秒到几分钟，中间夹着 LLM 调用；把 LLM 调用包在事务里会长时间占用数据库连接和行锁，连接池直接被打穿。我们的原则是"事务只包一条 CAS 语句"。

**跨资源一致性（DB + Redis + MQ）怎么办？**
不做分布式事务，用 **Saga + 对账补偿**：配额状态 `INIT → RESERVED → SETTLED / REFUNDED`，每一步都能从中间态继续；`QuotaReconciliationJob` 定期扫描悬挂记录补偿。代价是"最终一致"，不是强一致。

**追问：CAS 之后进程崩了怎么办？**
租约（lease_until）+ `RunRecoveryJob` 用 `FOR UPDATE SKIP LOCKED` 抢过期任务，多实例不会抢同一条。

**雷区**：不要说"我们用了分布式事务/两阶段提交"，代码里没有。

## 3. Redis

**问：Redis 在你项目里承担什么角色？**

| 用途 | 实现 | 关键点 |
|---|---|---|
| 配额令牌桶 | Lua 脚本原子预扣/退还 | 读-改-写必须原子，否则并发下超发 |
| 幂等状态机 | Lua CAS | 重复请求返回 409 |
| 事件缓冲/回放 | 按 runId 分桶，容量上限 | 慢消费者 `DROP_OLDEST` |
| 租约轻量互斥 | SET NX + TTL | Redis 挂掉退化为 DB 租约，不阻塞主流程 |

**问：缓存穿透、击穿、雪崩怎么处理？**

- **穿透**：工具授权查询"查不到"也缓存空集合（Caffeine 60s），避免每次打库；这是 `ToolRegistry` 里真实实现的。
- **击穿**：`cache/SingleFlight` 合并同一 key 的并发回源，只放一个请求打到下游。
- **雪崩**：我们缓存的是授权/前缀这类小数据，TTL 固定 60s，没有做随机化——**这是边界，不要吹**；真要防，应该加 TTL 抖动。

**追问：为什么用 Lua 而不是先 GET 再 SET？**
两步之间可能被其他客户端插入，出现竞态；Redis 执行 Lua 是单线程原子的，等价于 CAS。

**追问：热 key / 大 key？**
事件缓冲按 runId 分桶、单 run 有上限，不会出现单 key 无限增长；热点在"模型配额 key"，按模型维度分散。

**雷区**：项目用的是自研 Lua CAS，**不是 Redisson**，别说错。

## 4. 消息队列

**问：消息丢了怎么办？重复消费怎么办？**

- 投递语义按**至少一次**设计，不做端到端 exactly-once。
- 重复消费靠幂等：工具层 `(runId, toolCallId)`、报表任务 `report_task` 状态 + 唯一约束。
- 失败进 DLQ：`report.exchange.dlx → report.queue.dlq`，由人工或补偿任务处理（`RabbitConfig`）。
- 事件顺序不依赖 MQ：每个事件自带单调递增 `seq`，重连按 `Last-Event-ID` 回放。

**追问：为什么用 RabbitMQ 不用 Kafka？**
我们的消息是 run 维度的控制流（量不大、要求低延迟、需要 DLX 和路由），不是日志流；Kafka 的优势在吞吐和回溯，运维成本也更高。选型要和场景匹配。

**雷区**：不要说"保证 exactly-once"；也不要说"用了事务消息"。

## 5. 并发与线程模型

**问：WebFlux 里混了 JDBC，阻塞怎么办？**

所有阻塞调用（JDBC、文件读取）都切到 `Schedulers.boundedElastic()`，事件循环线程只做编排。代价是 boundedElastic 默认队列也会排队，所以同轮工具还要限并发（`maxConcurrency=4`），否则一次 20 个工具调用会把弹性线程池占满。

**问：同轮多个工具调用怎么并行又不乱序？**
`flatMap` + `maxConcurrency` 有界并行，结果按工具调用原始顺序回填消息，保证可复现。

**问：并发计数怎么做的？**
`RunContext` 里工具计数、事件序号用 `AtomicInteger/AtomicLong`；事件发射 `synchronized`，保证 seq 与发射顺序一致。

**追问：WebFlux vs 虚拟线程？**
见 Q8：核心负载是长连接与流式输出，背压和事件总线本来就要自己写，WebFlux 更顺手。

**雷区**：不要说"全链路无阻塞"——JDBC 就是阻塞的，只是切了线程池。

## 6. JVM 与性能

**问：压测时 JVM 参数怎么设的？**
`-Xmx512m`，验证小堆下不 OOM；这样可以说明内存占用是可控的，而不是靠堆大硬扛。

**问：有没有看 GC？**
没有采集 GC 日志，所以**不要报 GC 次数和 Pause 时间**。如果面试官追问，正确回答是："我只验证了不 OOM 和 P99，GC 指标没采，这是下一步要补的。"

**问：大对象在哪？**
`float[1024]` 的向量（约 4KB/条）、SSE 事件字符串、LLM 响应体。向量按需生成不缓存全量，事件有单条上限。

**追问：OOM 怎么排查？**
`jmap -dump` → MAT 看支配树；先分"内存泄漏"还是"流量突增"；再看是否有大 key/大结果集一次性加载。

## 7. 多实例与扩展性

**问：部署两个实例，怎么保证同一个 run 不被跑两次？**

1. Redis 租约做轻量互斥（快速失败）；
2. DB 租约 + 条件 UPDATE CAS 做最终裁决；
3. 恢复任务 `FOR UPDATE SKIP LOCKED`，多实例不会抢同一条。

**问：QPS 涨 10 倍，瓶颈在哪？**
按顺序：模型配额（最先打满）→ 数据库连接池 → 事件总线内存 → 弹性线程池。对应的扩容手段：加模型 key/提高 TPM、连接池与只读库、事件落盘/缩短回放窗口、工具并发与线程池调优。

**问：降级策略？**
embedding 失败 → 无记忆继续跑；MCP 不可用 → 只告警不影响启动；模型失败 → fallback 链 + 熔断半开；事件积压 → `DROP_OLDEST` + 回放兜底。

**雷区**：没有多活/多机房实测，别说"高可用多活"。

## 8. Spring 相关

**问：为什么工具扫描用 `SmartInitializingSingleton` 而不是 `@PostConstruct`？**
构造期扫描会触发容器实例化全部 `@Component`，和 `AgentRuntime → ReActLoop → ToolRegistry` 形成构造器循环依赖，应用起不来。推迟到单例全部创建完再扫描，日志里注释写得清清楚楚。

**问：遇到过什么装配问题？**
真实事故：`GenAiTelemetry` 有两个构造器但都没标 `@Autowired`，Spring 去找无参构造器，抛 `No default constructor found`，应用完全起不来——而当时 207 个单测全绿。补了 `ApplicationContextRunner` 装配测试做回归。

**问：`@Order` 能保证 `afterSingletonsInstantiated` 的顺序吗？**
**不能**。它按 bean 定义顺序回调，`@Order` 不参与这个排序。所以 MCP 注册器不依赖顺序，靠 ConcurrentHashMap + `putIfAbsent` + 名称前缀保证安全。

**问：AOP 代理对注解扫描有什么影响？**
`ctx.getBeansWithAnnotation()` 拿到的是代理对象，方法注解要看目标类，所以用 `AopUtils.getTargetClass(bean)`。

## 9. 项目深挖 10 问（照着准备）

| 问题 | 一句话答法 |
|---|---|
| 为什么自研 LLM 网关，不用 SDK？ | 要统一做路由、fallback、熔断、配额、埋点；SDK 各写各的，治理无法收口（ADR-0002） |
| 为什么不用 LangChain4j / Spring AI？ | 编排需要精确控制超时、挂起、幂等和事件序号，框架抽象会挡住这些；工具协议本身很薄 |
| 为什么选 pgvector 不选 Milvus？ | 记忆量小、要事务一致性和运维简单；数据量或 QPS 上来再换（ADR-0006） |
| 一次慢 run 怎么定位？ | `runId` 串 OTel trace：`invoke_agent → chat → execute_tool`，看哪段 span 最长，再看 step 表与 tool_invocation |
| 灰度怎么做的？ | 模型金丝雀按权重切流，不改变 fallback 顺序（`agentflow.llm.canary`） |
| 怎么防 prompt 注入？ | `PromptInjectionGuard` + 工具白名单 + 租户参数不接受模型传入 |
| 怎么保证工具参数正确？ | JSON Schema 校验在 `ToolExecutor`，不合规直接返回 `TOOL_ARGS_INVALID`，不执行 |
| 多租户怎么隔离？ | 租户来自 API Key，不接受工具参数伪造；所有查询带 `tenant_id`；工具按租户授权 |
| 配额扣错了怎么办？ | Saga 三种状态 + 对账任务补偿；预留超时自动释放 |
| 流量涨 10 倍先做什么？ | 先看模型配额与 DB 连接，再看事件缓冲；不做无限扩容，先做限流与降级 |

---

# 第三部分：Agent / LLM 应用岗高频追问

> Agent 岗和普通后端岗的差别：面试官不太问八股，主要追问"模型不可控，你怎么让它可控"。
> 下面 20 题按面试出现频率排序，每题都能指到代码。

## A. 基本认知

**1. Agent 和 Workflow 的区别？你这个算 Agent 吗？**

判断标准是"下一步做什么由谁决定"：Workflow 的路径是写死的，Agent 的下一步由模型在运行时决定。
我们两种都支持：`mode=REACT` 由模型自主决定；`mode=PLAN_EXECUTE` 先生成计划、再按计划执行。
**证据**：`agent/AgentRuntime.java` 按 mode 分发、`agent/PlanExecuteLoop.java`。

**2. ReAct 的原理是什么？**

Reason + Act 交替：模型先输出思考与工具调用，服务端执行工具把 Observation 回灌，再进入下一轮，直到模型直接给出最终答复。
**证据**：`agent/ReActLoop.java`，每轮 `LLM → tool_calls → 执行 → 结果回灌`。

**3. 为什么不用 LangChain4j / Spring AI？**

编排层需要精确控制超时预算、挂起恢复、幂等和事件序号，框架的抽象会挡住这些细节；工具协议本身很薄（name + JSON Schema），自研成本可控。
**证据**：`docs/adr/0002-自研LLM网关而非用SDK.md`。

## B. 可控性（最高频）

**4. Agent 跑飞/死循环怎么办？**

五道闸，任一触发就正常收尾而不是无限跑：

| 闸 | 阈值 | 代码 |
|---|---|---|
| 最大步数 | 12 | `LoopGuard` |
| 最大工具调用数 | 8 | `LoopGuard` |
| 墙钟总时长 | 120s（run 硬预算 300s） | `LoopGuard` + `AgentRuntime` |
| token 预算 | 32k | `LoopGuard` |
| 重复调用指纹 | 同工具 + 同参数出现 2 次 | `LoopGuard#checkRepeat` |

指纹做了空白归一化，避免模型改个空格就绕过检测。

**5. 模型输出的 JSON 格式不对怎么办？**

`OutputProtocolGuard` 校验：有 tool_calls 时，每个 `arguments` 必须是合法 JSON 对象。
不合规不让 run 失败，而是把"错误 + 协议说明"作为系统消息回灌，最多 **2 次**；超限才以 `PROTOCOL_INVALID` 失败。
回灌重试走同一个 `loop()` 入口，**天然计入步数预算**，不会出现"无限重试"。

**6. 模型编造工具参数怎么办？**

服务端 JSON Schema 校验在 `ToolExecutor`，不合规直接返回 `TOOL_ARGS_INVALID` 让模型自纠，绝不带着脏参数执行。
另外**租户 ID 不允许模型传入**，只能从 `RunContext` 取，防止伪造越权。

**7. 高风险操作（删除/下线）怎么控制？**

工具声明 riskLevel，ReActLoop 在执行前**整轮预判**，命中高风险就挂起（不是失败）：释放租约、写审批单、落 `state_json`；审批通过后从快照续跑，工具恰好执行一次。
**证据**：`agent/ReActLoop.java`、`run/ApprovalService.java`、`tool/ToolExecutor.java`。

**8. 怎么防 prompt injection？**

三层：
1. 入口规则检测（中英双语正则，HIGH/MEDIUM/LOW 分级，`guard/PromptInjectionGuard.java`）；
2. 工具白名单 + 租户授权，注入成功也调不到越权工具；
3. 工具结果回灌前脱敏（`audit/SensitiveMasker.java`）。

**边界**：规则检测不是万能的，真正的兜底是最小权限。

## B2. 人在回路 / 用户二次确认（HITL）

**1. Agent 为什么需要二次确认？**

因为模型的输出是"建议"而不是"授权"。删除资产、下线主机、改配置这类不可逆操作，一旦模型判断错，代价由业务承担。二次确认把"模型决定"和"人决定"分开：模型只负责提出调用意图，人负责放行。

**2. 是所有工具都要确认吗？**

不是。按 `riskLevel` 分级，只有 `riskLevel >= 3` 才挂起审批；只读工具直接执行。
如果每个工具都确认，Agent 就退化成了"点点点"，反而没人认真看——**确认疲劳**会让审批流于形式。

**3. 确认粒度是"每次调用"还是"整批"？**

**整轮预判**：在真正执行前先扫一遍本轮的 tool_calls，只要有一个高风险，就把整批挂起，而不是执行一半再停。
原因：执行一半再挂起会留下"半成品状态"——已执行的工具不能回滚，未执行的又要等审批，恢复逻辑会变得极难推理。

**4. 用户点了确认，模型会不会重新生成一遍参数？**

不会。确认的是**快照**：`state_json` 里保存了挂起的 tool_calls（含 name、arguments、callId），审批通过后直接补执行这一批，不再回头问模型。
这是关键的"确认与执行分离"——否则用户确认的是 A 参数，模型重跑变成 B 参数，审批就失去意义了。

**5. 用户重复点确认、或者两个审批人同时点怎么办？**

两层 CAS，只有第一次生效：

```sql
UPDATE t_approval SET status='APPROVED' WHERE run_id=? AND step_index=? AND status='PENDING'
UPDATE t_agent_run SET state='PENDING' WHERE run_id=? AND state='WAITING_APPROVAL'
```

第一次更新行数为 1，后续为 0，直接返回 `APPROVAL_STATE_CONFLICT`。不会出现"批两次、跑两次"。

**6. 确认期间服务重启 / 用户断线怎么办？**

挂起时已经落库：`state_json`（完整上下文 + 待执行批次 + 事件序号）+ 释放租约，**不占线程**。
重启后审批仍可裁决，通过后由 `RunService.resumeAfterApproval` 从快照恢复，事件序号接续快照，不会丢事件或主键冲突。

**7. 用户拒绝了呢？**

run 置 `CANCELED`、`error_code=APPROVAL_REJECTED`，该批工具**一个都不执行**，不产生副作用；已经执行过的前置步骤保留审计记录。
实测口径：挂起期间 `t_asset.deleted=0`，approve 后 `=1`，证明没有"偷偷执行"。

**8. 审批一直没人处理呢？**

审批单有超时（默认 30 分钟），由审批入口/对账任务惰性收敛为 `TIMEOUT`，run 不会无限期挂在 `WAITING_APPROVAL`。

**9. 怎么防止模型"自己批准自己"？**

审批是独立 HTTP 入口 + 租户归属校验，越权审批直接拒绝；模型只能产出 tool_call，不能改审批状态。
`ctx.isCallApproved(callId)` 只由服务端在续跑时标记，模型参数里没有这个字段，也无法伪造。

**10. 如果业务要求"两次确认"（先确认意图、再确认参数），怎么加？**

在现有状态机上再加一级：`WAITING_INTENT_CONFIRM → WAITING_PARAM_CONFIRM → RUNNING`，两级都 CAS。
代价是多一次人机往返、状态机分支翻倍。
我们当前没做，因为确认卡片里已经展示了工具名 + 完整参数，一次确认同时覆盖"要不要做"和"按什么参数做"；只有参数体量大到一屏放不下时，拆两级才有意义。

**11. 二次确认会不会把长任务拖死？**

不会，因为挂起是**释放资源**而不是**占用等待**：释放租约、不占线程、连接可复用；恢复靠事件驱动（审批入口直接拉起续跑），不靠轮询。

| 追问 | 一句话 |
|---|---|
| 为什么整批挂起 | 避免执行一半留下不可回滚的半成品 |
| 确认后为什么不重新问模型 | 确认的是快照，重生成会让审批失效 |
| 怎么防重复审批 | `t_approval` + `t_agent_run` 双层 CAS |
| 挂起占资源吗 | 不占，释放租约、不占线程 |
| 拒绝后有没有副作用 | 该批工具一个都不执行，审计留痕 |
| 能不能绕过 | 审批独立入口 + 租户校验，模型无法自证已批准 |

## C. 上下文与记忆

**9. 上下文窗口怎么管理？超了怎么办？**

token 预算按比例切分（system 0.10 / tools 0.15 / history 0.45 / output 0.30）；历史占比超过 90% 触发摘要压缩：早期历史压成一条摘要，**最近一轮原样保留**，保证 tool_call 与 tool_result 配对不被截断。
**证据**：`agent/ContextCompressor.java`、`AgentFlowProperties.Agent#tokenBudgetRatio`。

**10. prompt 怎么拼？为什么要管前缀稳定？**

约定"最稳定 → 最易变"：固定角色说明 + 工具 schema（按 name 字典序）在前，记忆召回 / 计划 / 当前时间追加在后。
指纹只覆盖稳定前缀，动态内容变化不会让指纹漂移，前缀缓存才能复用。
**证据**：`prompts/PromptAssembler.java`、`PromptPrefixMeter.java`。

**11. 记忆怎么写、怎么召回？**

- 写：`memory_write` 工具，`content_hash` + `(tenant_id, content_hash)` 去重，重复内容不写入。
- 召回：开跑前预检索注入一次，运行中模型也能调 `memory_recall`；阈值 0.75 过滤 + 时效衰减重排 + 候选窗口 topK×3 + 关键词兜底。
- 冲突：注入时明确"与用户最新指令冲突，以最新指令为准"。

**12. 记忆召回不准怎么评估？**

离线夹具对比排序策略：Recall@5 0.80 → 1.00、Precision@5 0.32 → 0.40（`MemoryRecallStrategyEvalTest`）。
**必须说清**：这是合成夹具上的策略差异，不是线上 A/B；线上召回率监控还没做。

## D. 工具协议

**13. Function Calling 是模型真的执行了工具吗？**

不是。模型只输出 `{name, arguments}` 的结构化意图，真正执行在服务端。所以服务端必须自己校验参数、控权限、做幂等——这是很多人答错的地方。

**14. MCP 和 Function Calling 有什么区别？**

Function Calling 是**模型输出格式**；MCP 是**工具发现与调用的协议**（tools/list、tools/call）。
我们把 MCP 当工具来源：远端工具转成 `ToolMeta` 注册进 `ToolRegistry`，执行仍走 `ToolExecutor`，所以治理能力全部继承。
**边界**：只实现了 streamable HTTP，没有 stdio；默认关闭。

**15. 工具超时/失败怎么处理？**

单工具独立超时；失败结果作为 Observation 回灌让模型决策；同轮全部失败才判定失败。重试安全由 `(runId, toolCallId)` 幂等保证。

## E. 长任务可靠性

**16. Agent 要跑几分钟，用户断线了怎么办？**

SSE 事件带单调递增 `seq`，重连带 `Last-Event-ID` 回放；慢消费者 `DROP_OLDEST` + `stream.lagged`，不阻塞生产端。

**17. 服务重启，跑到一半的任务怎么办？**

`state_json` 快照 + 租约；恢复任务用 `FOR UPDATE SKIP LOCKED` 抢过期 run，多实例不会抢同一条；审批挂起的批次也在快照里，恢复后精确补执行。

## F. 效果评估（最容易被问倒）

**18. 你怎么评估 Agent 的效果？**

诚实答法：**没有端到端 eval**，这是当前最大短板。已有的只有：209 个用例、召回离线夹具、压测指标。
如果要补，我会这么做：
1. 从真实流量采样 200 条任务，人工标注"期望工具序列 + 最终答案要点"；
2. 指标：任务成功率、工具选择正确率、平均步数、token 成本、P95 时延；
3. 主观质量用 LLM-as-judge 打分，但要和人工标注对齐后再用；
4. 每次改 prompt / 换模型跑回归，防止"改一个场景坏三个场景"。

**为什么这个问题重要**：Agent 的迭代靠 eval，没有 eval 就只能凭感觉调 prompt。

**19. 怎么降低 token 成本？**

上下文压缩、工具结果截断（`tool-result-max-tokens`）、稳定前缀复用、fallback 到小模型、配额与限流。
**雷区**：没有做过成本对比实验，别报"降本 X%"。

**20. 为什么不做多 Agent 协作？**

当前任务的工具边界清晰，单 Agent + 工具已经能覆盖；多 Agent 会引入状态同步、责任归属、成本翻倍和不可控性。
真要做，形态是 supervisor 拆子任务 + 子任务隔离上下文 + 共享只读状态，而不是让 Agent 互相聊天。

## Agent 岗一句话速查

| 问题 | 答案关键词 |
|---|---|
| 怎么防跑飞 | 五道闸 + 重复指纹 + 结构化输出最多回灌 2 次 |
| 怎么防幻觉参数 | 服务端 JSON Schema 校验，租户参数不接受模型传入 |
| 怎么控高风险 | 风险分级 + 整轮预判 + 挂起审批 + 幂等恰好一次 |
| 上下文超了 | 预算按比例切分 + 超 90% 摘要压缩 + 最近一轮不压 |
| 记忆怎么用 | hash 去重写入 + 预检索注入 + 阈值/衰减/窗口/关键词兜底 |
| 断线/重启 | seq + Last-Event-ID 回放；state_json + 租约 + SKIP LOCKED |
| 怎么评估 | 承认没做端到端 eval，给出采样 + 指标 + LLM-as-judge 方案 |
| MCP | 工具来源适配层，执行链路不变 |

## 面试红线（不要说的话）

| 不要说 | 原因 |
|---|---|
| "支撑百万 QPS / 高可用多活" | 没有集群实测，一问就露 |
| "检索准确率提升 25%" | 只有离线夹具的相对差异，没有线上 A/B |
| "MCP 生产验证过" | 只做了本地联调，默认还是关闭状态 |
| "覆盖率 90%" | 只有 209 个用例，没有覆盖率结论就不要报 |
| "Agent 任务成功率 95%" | 没有端到端 eval，只有压测和单测，报不出来 |
| "用了 pgvector 所以比专用向量库快" | 没做过对比压测 |

## 一页速查

| 问题 | 一句话答案 | 硬数字 |
|---|---|---|
| query 理解 | 不做模型改写；入口归一化 + 意图/关键词，向量空召回时关键词兜底 | 无 |
| 检索优化 | 候选窗口 topK → topK×3 | Recall@5 0.80 → 1.00 |
| MCP | 已实现接入（HTTP + JSON-RPC），默认关闭 | 无 |
| 并发雪崩 | 令牌桶只扣不退，补 refund | 失败率 81% → 0% |
| 幂等 | Redis 状态机 + Lua CAS + 工具二级幂等 | 重复请求 409 |
| 断线 | Last-Event-ID 回放 + 慢消费者隔离 | — |
| 审批 | 挂起释放租约，快照续跑 | 副作用 0 → 1 次 |
