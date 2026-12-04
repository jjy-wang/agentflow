package cn.com.agentflow.memory;

import cn.com.agentflow.config.AgentFlowProperties;
import cn.com.agentflow.query.QueryUnderstanding;
import cn.com.agentflow.query.QueryUnderstandingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * 长期记忆预检索：把本轮用户问题转向量后做 pgvector 召回，
 * 渲染成 system prompt 的独立小节。召回是增强能力，任何异常都降级为“无记忆”，
 * 绝不允许向量库故障导致 run 失败。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MemoryRetrievalService {

    /** 单条记忆注入上限，避免召回内容反向撑爆上下文预算 */
    private static final int MAX_ITEM_CHARS = 500;

    private final EmbeddingService embeddingService;
    private final VectorMemory vectorMemory;
    private final QueryUnderstandingService queryUnderstanding;
    private final AgentFlowProperties props;

    /**
     * 召回并渲染记忆小节；关闭开关、无 query、无命中均返回空串。
     *
     * @param tenantId 租户 ID（来自 RunContext，不接受模型传参）
     * @param query    本轮用户问题
     */
    public Mono<String> recallSection(String tenantId, String query) {
        AgentFlowProperties.MemoryPreRetrieval config = props.getAgent().getMemoryPreRetrieval();
        if (!config.isEnabled() || query == null || query.isBlank()) {
            return Mono.just("");
        }
        long tenant;
        try {
            tenant = Long.parseLong(tenantId);
        } catch (NumberFormatException e) {
            log.warn("预检索跳过：租户 ID 非法 tenantId={}", tenantId);
            return Mono.just("");
        }
        QueryUnderstanding understanding = queryUnderstanding.understand(query);
        if (understanding.normalized().isBlank()) {
            return Mono.just("");
        }
        return embeddingService.embed(understanding.normalized())
                .flatMap(vector -> vectorMemory.recall(tenant, vector, config.getTopK())
                        .flatMap(items -> fallback(tenant, understanding, items, config.getTopK())))
                .map(this::render)
                .defaultIfEmpty("")
                .onErrorResume(e -> {
                    log.warn("长期记忆预检索失败，降级为无记忆: tenantId={} err={}", tenantId, e.toString());
                    return Mono.just("");
                });
    }

    /**
     * 向量召回为空时用关键词做一次兜底。
     * 向量召回为空有两种成因：相似度全部低于阈值，或 embedding 服务降级返回空向量；
     * 两种情况都值得用 query 里的关键词做字面匹配，总比"一条记忆都用不上"强。
     */
    private Mono<List<VectorMemory.MemoryItem>> fallback(long tenant, QueryUnderstanding understanding,
                                                         List<VectorMemory.MemoryItem> items, int topK) {
        if (items != null && !items.isEmpty()) {
            return Mono.just(items);
        }
        return vectorMemory.keywordRecall(tenant, understanding.keywords(), topK);
    }

    private String render(List<VectorMemory.MemoryItem> items) {
        if (items == null || items.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(256);
        sb.append("\n\n【长期记忆·自动召回】\n")
                .append("以下为与本轮问题相关的历史记忆，仅作参考；若与用户最新指令冲突，以用户最新指令为准。\n");
        int index = 1;
        for (VectorMemory.MemoryItem item : items) {
            String content = item.content() == null ? "" : item.content();
            if (content.length() > MAX_ITEM_CHARS) {
                content = content.substring(0, MAX_ITEM_CHARS) + "...";
            }
            sb.append(index++).append(". (").append(String.format("%.2f", item.score()))
                    .append(") ").append(content).append('\n');
        }
        return sb.toString();
    }
}
