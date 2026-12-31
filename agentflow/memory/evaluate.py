"""离线召回评估夹具：对比"候选窗口 = topK"与"候选窗口 = topK×3"。

为什么不是线上 A/B：这里只有 10 条查询 × 10 条候选的构造夹具，
用来验证排序策略本身的行为差异，不代表线上召回率。
夹具构造的是真实机制：SQL 按余弦距离粗排，最终按
`score = similarity * weight * exp(-lambda*天数)` 精排；
窗口取 topK 时，衰减后分数更高的候选根本没进候选集。
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .recall import rank_and_filter


@dataclass
class Case:
    query: str
    rows: list[dict]
    relevant: set[int]


def _case(index: int, rng: random.Random) -> Case:
    """一条查询的候选集：1 条相关项在窗口内，1 条相关项在窗口外（第 6 位）。"""
    relevant = {f"q{index}-rel-a", f"q{index}-rel-b"}
    rows: list[dict] = []
    for i in range(5):
        if i == 2:
            # 窗口内就有一条相关项：新、权重高，精排会把它顶到第一
            rows.append({"id": f"q{index}-rel-a", "content": f"第 {index} 组相关事实 a",
                         "similarity": round(0.88 - i * 0.01, 3), "weight": 1.0, "age_days": 0.5})
            continue
        rows.append({
            "id": f"q{index}-stale-{i}", "content": f"第 {index} 组陈旧记录 {i}",
            "similarity": round(0.90 - i * 0.01, 3), "weight": 0.5, "age_days": 900.0,
        })
    # 第 6~8 位：另一条相关项在窗口外，只有放大窗口才进候选集
    for i in range(3):
        rows.append({
            "id": f"q{index}-rel-{'b' if i == 0 else f'mid-{i}'}",
            "content": f"第 {index} 组相关事实 b" if i == 0 else f"第 {index} 组中间记录 {i}",
            "similarity": round(0.86 - i * 0.01, 3), "weight": 1.0, "age_days": 0.5,
        })
    for i in range(2):
        rows.append({
            "id": f"q{index}-noise-{i}", "content": f"第 {index} 组噪声 {i}",
            "similarity": round(0.62 + rng.random() * 0.05, 3), "weight": 1.0, "age_days": 2.0,
        })
    return Case(query=f"查询 {index}", rows=rows, relevant=relevant)


def build_cases(count: int = 10, seed: int = 7) -> list[Case]:
    rng = random.Random(seed)
    return [_case(index, rng) for index in range(count)]


def _metrics(picked: list, relevant: set[str], k: int) -> tuple[float, float]:
    ids = [item.id for item in picked]
    hits = sum(1 for item_id in ids if item_id in relevant)
    recall = hits / len(relevant) if relevant else 0.0
    precision = hits / k
    return recall, precision


def evaluate(window_multiplier: int, cases: list[Case] | None = None, top_k: int = 5,
             threshold: float = 0.75, lambda_: float = 0.01) -> dict:
    cases = cases or build_cases()
    recalls, precisions = [], []
    for case in cases:
        window = top_k * window_multiplier
        picked = rank_and_filter(case.rows[:window], top_k, threshold, lambda_)
        recall, precision = _metrics(picked, case.relevant, top_k)
        recalls.append(recall)
        precisions.append(precision)
    return {
        "window": f"topK×{window_multiplier}",
        "recall@5": round(sum(recalls) / len(recalls), 3),
        "precision@5": round(sum(precisions) / len(precisions), 3),
    }


def run_eval() -> dict:
    cases = build_cases()
    return {
        "cases": len(cases),
        "naive": evaluate(1, cases),
        "windowed": evaluate(3, cases),
    }
