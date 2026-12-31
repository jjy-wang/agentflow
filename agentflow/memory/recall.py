"""召回排序策略与关键词抽取（可离线评估，不依赖数据库）。"""

from __future__ import annotations

import math
import re

from ..storage.base import MemoryItem

_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]*|[\u4e00-\u9fff]{2,}")
_STOP = {"的", "了", "吗", "呢", "帮我", "一下", "请问", "我们", "之前", "记得", "回忆",
         "那台", "这台", "那个", "这个", "查一下"}


def rank_and_filter(rows: list[dict], limit: int, threshold: float,
                    lambda_: float) -> list[MemoryItem]:
    """候选 → 阈值过滤 → 时效衰减加权重排 → 截断 topK。

    similarity 是余弦相似度（关键词兜底时是字面命中率），
    score = similarity * weight * exp(-lambda * 天数)，最终按 score 排序。
    """
    items: list[MemoryItem] = []
    for row in rows:
        similarity = float(row.get("similarity") or 0.0)
        if similarity < threshold:
            continue
        weight = float(row.get("weight") or 1.0)
        age_days = float(row.get("age_days") or 0.0)
        score = similarity * weight * math.exp(-lambda_ * age_days)
        raw_id = row["id"]
        item_id = raw_id if isinstance(raw_id, str) else int(raw_id)
        items.append(MemoryItem(item_id, str(row.get("content") or ""), similarity, score))
    items.sort(key=lambda item: item.score, reverse=True)
    return items[:limit]


def keyword_terms(query: str, limit: int = 6) -> list[str]:
    """零额外模型调用的关键词抽取：拉丁词整体保留，中文按二字滑窗。"""
    terms: list[str] = []
    for match in _TOKEN.finditer(query or ""):
        token = match.group(0)
        if token in _STOP:
            continue
        if re.fullmatch(r"[\u4e00-\u9fff]+", token):
            if len(token) <= 4:
                terms.append(token)
            else:
                terms.extend(token[i:i + 2] for i in range(0, len(token) - 1))
        else:
            terms.append(token)
    seen: set[str] = set()
    unique = []
    for term in sorted(terms, key=len, reverse=True):
        if term in seen or len(term) < 2:
            continue
        seen.add(term)
        unique.append(term)
    return unique[:limit]


def render_memory_block(items: list[MemoryItem]) -> str:
    if not items:
        return ""
    lines = [f"- (相似度 {item.similarity:.2f}) {item.content}" for item in items]
    return "【长期记忆·自动召回】\n" + "\n".join(lines)
