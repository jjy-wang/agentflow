package cn.com.agentflow.memory;

import cn.com.agentflow.config.AgentFlowProperties;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 长期记忆（pgvector）。
 * 写入：content_hash 做 (tenant_id, content_hash) 级去重，重复内容 ON CONFLICT DO NOTHING。
 * 召回：余弦距离 <-> 排序取候选，再用 score = similarity * weight * exp(-lambda * 天数) 重排，
 * 低于相似度阈值的不召回。JDBC 阻塞调用统一切到 boundedElastic。
 */
@Service
public class VectorMemory {

    private final JdbcTemplate jdbc;
    private final AgentFlowProperties props;

    public VectorMemory(JdbcTemplate jdbc, AgentFlowProperties props) {
        this.jdbc = jdbc;
        this.props = props;
    }

    /** 召回结果：similarity 为余弦相似度，score 为加权时效衰减后的最终得分 */
    public record MemoryItem(long id, String content, double similarity, double score) {
    }

    /** 写入记忆；空向量（embedding 服务降级）直接跳过，避免写入 NULL 向量 */
    public Mono<Void> save(long tenantId, Long sessionId, String content, float[] embedding, float weight) {
        if (embedding == null || embedding.length == 0) {
            return Mono.empty();
        }
        return Mono.fromRunnable(() -> jdbc.update(
                        "INSERT INTO t_memory(tenant_id, session_id, content, content_hash, embedding, weight) "
                                + "VALUES (?, ?, ?, ?, ?::vector, ?) "
                                + "ON CONFLICT (tenant_id, content_hash) DO NOTHING",
                        tenantId, sessionId, content, sha256Hex(content), toVectorLiteral(embedding), weight))
                .subscribeOn(Schedulers.boundedElastic())
                .then();
    }

    /** 召回：先按余弦距离取 topK×candidateMultiplier 个候选，再按相似度阈值过滤、时效衰减重排、截断到 topK */
    public Mono<List<MemoryItem>> recall(long tenantId, float[] queryEmbedding, Integer topK) {
        if (queryEmbedding == null || queryEmbedding.length == 0) {
            return Mono.just(List.of());
        }
        int limit = topK == null ? props.getMemory().getRecallTopK() : topK;
        int window = Math.max(limit, limit * Math.max(1, props.getMemory().getCandidateMultiplier()));
        String vector = toVectorLiteral(queryEmbedding);
        return Mono.fromCallable(() -> {
                    List<Map<String, Object>> rows = jdbc.queryForList(
                            "SELECT id, content, weight, "
                                    + "EXTRACT(EPOCH FROM (now() - created_at)) / 86400.0 AS age_days, "
                                    + "1 - (embedding <=> ?::vector) AS similarity "
                                    + "FROM t_memory "
                                    + "WHERE tenant_id = ? AND embedding IS NOT NULL "
                                    + "ORDER BY embedding <=> ?::vector "
                                    + "LIMIT ?",
                            vector, tenantId, vector, window);
                    return rankAndFilter(rows, limit,
                            props.getMemory().getRecallThreshold(),
                            props.getMemory().getWeightLambda());
                })
                .subscribeOn(Schedulers.boundedElastic());
    }

    /**
     * 关键词兜底召回：向量召回颗粒无收时，按内容包含匹配再捞一次。
     * <p>为什么需要：阈值 0.75 是刻意偏保守的取舍，低于阈值的记忆一条都不返回；
     * 当 query 很短、表述与历史记忆字面差异大时（如"华东那台出事的机器"），
     * 向量可能全部低于阈值，此时字面匹配往往能把相关记忆捞回来。
     * <p>只做字面匹配、不做分词，所以是兜底而非主路径；lexical 命中率直接作为相似度参与重排。
     */
    public Mono<List<MemoryItem>> keywordRecall(long tenantId, List<String> keywords, Integer topK) {
        List<String> usable = keywords == null ? List.of()
                : keywords.stream().filter(k -> k != null && !k.isBlank()).toList();
        if (usable.isEmpty()) {
            return Mono.just(List.of());
        }
        int limit = topK == null ? props.getMemory().getRecallTopK() : topK;
        StringBuilder where = new StringBuilder();
        for (int i = 0; i < usable.size(); i++) {
            if (i > 0) {
                where.append(" OR ");
            }
            where.append("content ILIKE ?");
        }
        String sql = "SELECT id, content, weight, "
                + "EXTRACT(EPOCH FROM (now() - created_at)) / 86400.0 AS age_days "
                + "FROM t_memory "
                + "WHERE tenant_id = ? AND embedding IS NOT NULL AND (" + where + ") "
                + "ORDER BY created_at DESC LIMIT ?";
        List<Object> args = new ArrayList<>(usable.size() + 2);
        args.add(tenantId);
        usable.forEach(k -> args.add("%" + escapeLike(k) + "%"));
        args.add(limit);
        double lambda = props.getMemory().getWeightLambda();
        return Mono.fromCallable(() -> {
                    List<Map<String, Object>> rows = jdbc.query(sql, (rs, rowNum) -> {
                        // 必须是一次赋值的 final 变量：下面内层 lambda 要捕获它
                        String raw = rs.getString("content");
                        final String content = raw == null ? "" : raw;
                        long hits = usable.stream()
                                .filter(k -> content.toLowerCase(Locale.ROOT)
                                        .contains(k.toLowerCase(Locale.ROOT)))
                                .count();
                        Map<String, Object> row = new HashMap<>(5);
                        row.put("id", rs.getLong("id"));
                        row.put("content", content);
                        row.put("weight", rs.getDouble("weight"));
                        row.put("age_days", rs.getDouble("age_days"));
                        // 字面命中率作为相似度：命中越多排得越前，再乘权重与时效衰减
                        row.put("similarity", (double) hits / usable.size());
                        return row;
                    }, args.toArray());
                    // 阈值传 0：字面命中本身就是召回依据，不再用向量阈值二次过滤
                    return rankAndFilter(rows, limit, 0.0, lambda);
                })
                .subscribeOn(Schedulers.boundedElastic());
    }

    /** LIKE 通配符转义：用户输入的 % 与 _ 必须当字面量处理，否则会成为全表匹配 */
    private static String escapeLike(String raw) {
        return raw.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    /**
     * 候选集 -> 最终召回：阈值过滤 -> 时效衰减加权重排 -> 截断 topK。
     * 抽成静态方法便于离线评估夹具直接比对排序策略，不依赖数据库。
     *
     * @param rows      SQL 已按余弦距离升序返回的候选行
     * @param limit     最终返回条数
     * @param threshold 余弦相似度下限，低于该值直接丢弃
     * @param lambda    时效衰减系数
     */
    static List<MemoryItem> rankAndFilter(List<Map<String, Object>> rows, int limit,
                                          double threshold, double lambda) {
        List<MemoryItem> items = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            double similarity = ((Number) row.get("similarity")).doubleValue();
            if (similarity < threshold) {
                continue;
            }
            double weight = ((Number) row.get("weight")).doubleValue();
            double ageDays = ((Number) row.get("age_days")).doubleValue();
            double score = similarity * weight * Math.exp(-lambda * ageDays);
            items.add(new MemoryItem(((Number) row.get("id")).longValue(),
                    (String) row.get("content"), similarity, score));
        }
        items.sort(Comparator.comparingDouble(MemoryItem::score).reversed());
        return items.size() > limit ? new ArrayList<>(items.subList(0, limit)) : items;
    }

    /** float[] 转 pgvector 字面量：[0.1,0.2,...] */
    static String toVectorLiteral(float[] vector) {
        StringBuilder sb = new StringBuilder(vector.length * 8 + 2);
        sb.append('[');
        for (int i = 0; i < vector.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(vector[i]);
        }
        return sb.append(']').toString();
    }

    private static String sha256Hex(String raw) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(raw.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("JDK 缺少 SHA-256 实现", e);
        }
    }
}
