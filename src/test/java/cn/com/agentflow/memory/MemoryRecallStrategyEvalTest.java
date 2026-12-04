package cn.com.agentflow.memory;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 召回策略离线评估。
 *
 * <p>对比两种策略在同一夹具上的表现：
 * <ul>
 *   <li>旧策略：SQL 候选窗口 = topK，阈值过滤与时效衰减重排都只能在窗口内进行；</li>
 *   <li>新策略：候选窗口 = topK × candidateMultiplier，过滤重排后再截断到 topK。</li>
 * </ul>
 *
 * <p>夹具是合成的、确定性的（不调用 embedding 服务、不连数据库），用于比较排序策略的
 * 相对差异，不代表线上绝对效果。数据形态刻意复刻真实问题：高相似度但陈旧且低权重的记忆
 * 挤占窗口，真正相关但语义略弱的记忆落在窗口边缘。
 */
class MemoryRecallStrategyEvalTest {

    private static final int TOP_K = 5;
    private static final double THRESHOLD = 0.75;
    private static final double LAMBDA = 0.01;
    private static final int MULTIPLIER = 3;
    private static final int QUERY_COUNT = 10;

    private record Case(List<Map<String, Object>> rows, Set<Long> relevant) {
    }

    @Test
    @DisplayName("放大候选窗口后 Recall@5 提升，且截断条数仍为 topK")
    void 候选窗口放大提升召回() {
        List<Case> cases = fixture();

        double legacyRecall = 0;
        double legacyPrecision = 0;
        double newRecall = 0;
        double newPrecision = 0;
        int sizeMismatch = 0;

        for (Case c : cases) {
            // 旧策略：SQL 只返回 topK 行，过滤与重排都发生在窗口内
            List<VectorMemory.MemoryItem> legacy =
                    VectorMemory.rankAndFilter(c.rows().subList(0, TOP_K), TOP_K, THRESHOLD, LAMBDA);
            // 新策略：窗口 = topK × 3（夹具共 10 行，全部进入候选）
            List<VectorMemory.MemoryItem> current =
                    VectorMemory.rankAndFilter(c.rows(), TOP_K, THRESHOLD, LAMBDA);

            legacyRecall += recall(legacy, c.relevant());
            legacyPrecision += precision(legacy, c.relevant());
            newRecall += recall(current, c.relevant());
            newPrecision += precision(current, c.relevant());
            if (current.size() > TOP_K) {
                sizeMismatch++;
            }
        }

        legacyRecall /= QUERY_COUNT;
        legacyPrecision /= QUERY_COUNT;
        newRecall /= QUERY_COUNT;
        newPrecision /= QUERY_COUNT;

        System.out.printf("召回策略评估（%d 个查询，标注相关项 %d 个，topK=%d，阈值=%.2f）%n",
                QUERY_COUNT, QUERY_COUNT * 2, TOP_K, THRESHOLD);
        System.out.printf("旧策略（窗口=topK）      Recall@5=%.2f  Precision@5=%.2f%n",
                legacyRecall, legacyPrecision);
        System.out.printf("新策略（窗口=topK×%d）   Recall@5=%.2f  Precision@5=%.2f%n",
                MULTIPLIER, newRecall, newPrecision);

        assertEquals(0, sizeMismatch, "放大窗口只影响候选集，返回条数必须仍被截断到 topK");
        assertTrue(newRecall > legacyRecall,
                "放大候选窗口后应能召回窗口边缘的相关记忆");
        assertEquals(1.0, newRecall, 1e-9, "夹具设计下新策略应召回全部相关项");
    }

    private static double recall(List<VectorMemory.MemoryItem> items, Set<Long> relevant) {
        long hits = items.stream().filter(i -> relevant.contains(i.id())).count();
        return (double) hits / relevant.size();
    }

    private static double precision(List<VectorMemory.MemoryItem> items, Set<Long> relevant) {
        long hits = items.stream().filter(i -> relevant.contains(i.id())).count();
        return (double) hits / TOP_K;
    }

    /**
     * 每个查询 10 条候选，按余弦相似度降序（模拟 SQL 的 ORDER BY）。
     * 其中 2 条相关：一条语义最强，另一条语义略弱但更新、权重更高，位置在第 3~6 名之间浮动。
     */
    private static List<Case> fixture() {
        double[] sims = {0.93, 0.92, 0.91, 0.90, 0.89, 0.88, 0.86, 0.85, 0.84, 0.80};
        List<Case> cases = new ArrayList<>(QUERY_COUNT);
        for (int q = 0; q < QUERY_COUNT; q++) {
            long base = q * 100L;
            long relA = base + 1;
            long relB = base + 2;
            int relBRank = 3 + (q % 4);
            List<Map<String, Object>> rows = new ArrayList<>(sims.length);
            for (int i = 0; i < sims.length; i++) {
                if (i == 0) {
                    rows.add(row(relA, sims[i], 1.0, 3));
                } else if (i == relBRank) {
                    // 相关但语义略弱：新写入、权重高，靠加权应能进入 topK
                    rows.add(row(relB, sims[i], 1.0, 2));
                } else if (i <= 5) {
                    // 不相关：相似度很高但陈旧、权重低，应被时效衰减压下去
                    rows.add(row(base + 10 + i, sims[i], 0.5, 300 + i * 40));
                } else {
                    // 不相关：较新，相似度中等
                    rows.add(row(base + 20 + i, sims[i], 1.0, 5 + i));
                }
            }
            Set<Long> relevant = new LinkedHashSet<>(List.of(relA, relB));
            cases.add(new Case(rows, relevant));
        }
        return cases;
    }

    private static Map<String, Object> row(long id, double similarity, double weight, double ageDays) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("content", "memory-" + id);
        row.put("weight", weight);
        row.put("age_days", ageDays);
        row.put("similarity", similarity);
        return row;
    }
}
