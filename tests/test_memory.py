from conftest import make_harness

from agentflow.memory.recall import keyword_terms, rank_and_filter, render_memory_block


def _rows() -> list[dict]:
    return [
        {"id": 1, "content": "高相似但陈旧", "similarity": 0.95, "weight": 0.4, "age_days": 800},
        {"id": 2, "content": "略低但新鲜", "similarity": 0.88, "weight": 1.0, "age_days": 0.1},
        {"id": 3, "content": "低于阈值", "similarity": 0.60, "weight": 1.0, "age_days": 0.1},
        {"id": 4, "content": "中等", "similarity": 0.80, "weight": 0.8, "age_days": 10},
    ]


def test_threshold_filters_low_similarity():
    items = rank_and_filter(_rows(), limit=10, threshold=0.75, lambda_=0.01)
    assert {item.id for item in items} == {1, 2, 4}


def test_ordering_uses_decayed_score_not_raw_similarity():
    items = rank_and_filter(_rows(), limit=10, threshold=0.75, lambda_=0.01)
    assert items[0].id == 2  # 新鲜优先于更相似但陈旧的
    assert items[-1].id == 1


def test_truncates_to_limit():
    items = rank_and_filter(_rows(), limit=2, threshold=0.75, lambda_=0.01)
    assert len(items) == 2


def test_keyword_terms_keep_latin_and_split_cjk():
    terms = keyword_terms("请回忆 10.0.0.1 那台华东的机器")
    assert "10.0.0.1" in terms
    assert any(term in {"华东", "机器"} for term in terms)


async def test_keyword_fallback_recalls_when_vector_misses():
    harness = await make_harness(recall_threshold=0.99)
    await harness.memory.write(1, None, "华东机房 asset-001 上个月发生过磁盘故障")

    items = await harness.memory.recall(1, "华东那台出事的机器", 3)

    assert items
    assert "华东" in items[0].content


async def test_write_is_deduplicated_by_content_hash():
    harness = await make_harness()
    first = await harness.memory.write(1, None, "资产 asset-001 属于支付业务线")
    second = await harness.memory.write(1, None, "资产 asset-001 属于支付业务线")

    assert first is True and second is False
    assert await harness.stores.memories.count(1) == 1


async def test_pre_retrieve_returns_prompt_block():
    harness = await make_harness(recall_threshold=0.01)
    await harness.memory.write(1, None, "用户偏好：先看高危漏洞")
    block = await harness.memory.pre_retrieve(1, "用户偏好：先看高危漏洞", 3)

    assert block.startswith("【长期记忆·自动召回】")
    assert "高危漏洞" in block


def test_render_memory_block_is_empty_without_items():
    assert render_memory_block([]) == ""
