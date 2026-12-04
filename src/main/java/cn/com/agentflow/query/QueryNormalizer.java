package cn.com.agentflow.query;

import java.util.regex.Pattern;

/**
 * query 归一化：只做无损清理，不改写语义。
 * <p>目的有三个：
 * <ul>
 *   <li>去掉零宽字符与不可见字符——它们会让 embedding 结果抖动，也会污染 prompt 指纹；</li>
 *   <li>压缩空白——同一句话的不同排版应当产生同一个向量，否则缓存与召回都不稳定；</li>
 *   <li>限长——超长 query 会直接吃掉上下文预算，入口处按 code point 截断，避免切断代理对。</li>
 * </ul>
 */
public final class QueryNormalizer {

    /** 零宽空格 / 零宽连接符 / BOM / 软连字符：对模型无意义，但对哈希与向量有影响 */
    private static final Pattern INVISIBLE = Pattern.compile("[\\u200B-\\u200D\\uFEFF\\u00AD]");

    /** 半角空白 + 全角空格 */
    private static final Pattern WHITESPACE = Pattern.compile("[\\s\\u3000]+");

    private QueryNormalizer() {
    }

    /**
     * @param raw      原始 query，可为 null
     * @param maxChars 截断上限（code point）；<=0 表示不截断
     */
    public static String normalize(String raw, int maxChars) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        String text = INVISIBLE.matcher(raw).replaceAll("");
        text = WHITESPACE.matcher(text).replaceAll(" ").trim();
        return truncate(text, maxChars);
    }

    /** 按 code point 截断：中文与 emoji 不会被切成半个字符 */
    static String truncate(String text, int maxChars) {
        if (maxChars <= 0 || text.codePointCount(0, text.length()) <= maxChars) {
            return text;
        }
        return text.substring(0, text.offsetByCodePoints(0, maxChars));
    }
}
