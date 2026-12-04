package cn.com.agentflow.query;

import cn.com.agentflow.config.AgentFlowProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * query 理解：归一化 + 规则化意图 + 关键词抽取。
 *
 * <p>刻意不调用模型：一次改写要多一次 LLM 往返（P99 +0.8~1.2s）并且成本翻倍，
 * 而收益高度依赖场景。这里的定位是"零延迟的入口治理"——保证进入 embedding、
 * 记忆召回和 prompt 的 query 是干净且可复现的，同时抽出关键词给召回兜底用。
 *
 * <p>规则化意图只用于打点与路由参考，不参与安全判定；
 * 写操作是否放行始终由工具风险等级 + 人工审批决定。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class QueryUnderstandingService {

    /** 写操作关键词：优先级最高，命中即 WRITE */
    private static final Set<String> WRITE_WORDS = Set.of(
            "删除", "清空", "下线", "封禁", "禁用", "重启", "执行", "修改", "更新", "创建", "新增", "写入", "提交");

    private static final Set<String> ANALYTICS_WORDS = Set.of(
            "统计", "汇总", "趋势", "分布", "多少", "占比", "平均", "排名", "环比", "同比", "最近");

    private static final Set<String> LOOKUP_WORDS = Set.of(
            "查询", "查看", "是什么", "有哪些", "为什么", "怎么", "如何", "是否", "列出", "详情");

    /** 口语化噪声词：对检索没有区分度，进入关键词只会拖低召回质量 */
    private static final Set<String> STOP_WORDS = Set.of(
            "的", "了", "是", "在", "和", "与", "及", "请", "帮", "我", "一下", "一个", "这个", "那个",
            "请问", "麻烦", "能不能", "可以", "吗", "呢", "啊", "把", "给", "对", "然后", "现在", "帮我");

    private final AgentFlowProperties props;

    public QueryUnderstanding understand(String raw) {
        AgentFlowProperties.QueryUnderstandingConfig config = props.getAgent().getQueryUnderstanding();
        int maxChars = Math.max(32, config.getMaxChars());
        String normalized = QueryNormalizer.normalize(raw, maxChars);

        if (!config.isEnabled() || normalized.isEmpty()) {
            return new QueryUnderstanding(normalized, Intent.GENERAL, List.of());
        }
        Intent intent = detectIntent(normalized);
        List<String> keywords = extractKeywords(normalized, Math.max(1, config.getMaxKeywords()));
        log.debug("query 理解: intent={} keywords={} len={}", intent, keywords, normalized.length());
        return new QueryUnderstanding(normalized, intent, keywords);
    }

    /**
     * 意图判定按风险从高到低：WRITE 命中优先于 ANALYTICS，避免"统计完再删掉"这类句子被归为只读。
     */
    Intent detectIntent(String text) {
        if (containsAny(text, WRITE_WORDS)) {
            return Intent.WRITE;
        }
        if (containsAny(text, ANALYTICS_WORDS)) {
            return Intent.ANALYTICS;
        }
        if (containsAny(text, LOOKUP_WORDS)) {
            return Intent.LOOKUP;
        }
        return Intent.GENERAL;
    }

    /**
     * 关键词抽取：按非字母数字切分，去掉停用词与单字噪声，保持出现顺序去重。
     * 中文没有分词，整段中文会作为一个词返回——它仍然能作为字面召回的子串使用。
     */
    List<String> extractKeywords(String text, int max) {
        LinkedHashSet<String> keywords = new LinkedHashSet<>();
        for (String token : text.split("[^\\p{L}\\p{N}]+")) {
            if (token.isBlank()) {
                continue;
            }
            String lower = token.toLowerCase(Locale.ROOT);
            if (STOP_WORDS.contains(lower) || token.codePointCount(0, token.length()) < 2) {
                continue;
            }
            keywords.add(token);
            if (keywords.size() >= max) {
                break;
            }
        }
        return new ArrayList<>(keywords);
    }

    private boolean containsAny(String text, Set<String> words) {
        for (String word : words) {
            if (text.contains(word)) {
                return true;
            }
        }
        return false;
    }
}
