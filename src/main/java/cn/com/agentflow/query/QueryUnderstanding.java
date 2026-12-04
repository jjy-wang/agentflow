package cn.com.agentflow.query;

import java.util.List;

/**
 * @param normalized 归一化后的 query，后续 embedding、记忆召回、prompt 都只用它
 * @param intent     规则化意图，仅用于打点与路由参考
 * @param keywords   关键词，供向量召回为空时做字面兜底召回
 */
public record QueryUnderstanding(String normalized, Intent intent, List<String> keywords) {
}
