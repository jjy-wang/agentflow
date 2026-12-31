"""Embedding：默认用无依赖的哈希向量，保证离线可跑；可切 OpenAI。"""

from __future__ import annotations

import hashlib
import math
import re

import numpy as np

_TOKEN = re.compile(r"[a-z0-9]+|[\u4e00-\u9fff]")


class HashingEmbedder:
    """词袋 + 哈希映射 + L2 归一化。

    特征：确定（同一文本永远同一向量）、零依赖、可离线复现；
    短板：同义改写相似度低，所以召回侧必须有关键词字面兜底。
    """

    def __init__(self, dim: int = 256) -> None:
        self.dim = dim

    def embed(self, text: str) -> list[float]:
        vec = np.zeros(self.dim, dtype=np.float64)
        tokens = _TOKEN.findall((text or "").lower())
        # 中文按单字 + 相邻二元组，缓解单字粒度过粗
        cjk = [t for t in tokens if len(t) == 1 and "\u4e00" <= t <= "\u9fff"]
        grams = cjk + ["".join(pair) for pair in zip(cjk, cjk[1:])]
        for token in tokens + grams:
            digest = hashlib.blake2b(token.encode("utf-8"), digest_size=8).digest()
            index = int.from_bytes(digest[:4], "big") % self.dim
            sign = 1.0 if digest[4] & 1 else -1.0
            vec[index] += sign
        norm = float(np.linalg.norm(vec))
        if norm == 0:
            return [0.0] * self.dim
        return [float(x) for x in (vec / norm)]

    async def aembed(self, text: str) -> list[float]:
        return self.embed(text)


class OpenAIEmbedder:
    def __init__(self, model: str = "text-embedding-3-small", api_key: str | None = None,
                 base_url: str | None = None) -> None:
        from langchain_openai import OpenAIEmbeddings

        self._inner = OpenAIEmbeddings(model=model, api_key=api_key, base_url=base_url)

    async def aembed(self, text: str) -> list[float]:
        return await self._inner.aembed_query(text)

    def embed(self, text: str) -> list[float]:
        return self._inner.embed_query(text)


def build_embedder(settings):
    if settings.embedding_provider == "openai":
        return OpenAIEmbedder(api_key=settings.llm_api_key, base_url=settings.llm_base_url)
    return HashingEmbedder(settings.embedding_dim)


def cosine(a: list[float], b: list[float]) -> float:
    if not a or not b:
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0 or nb == 0:
        return 0.0
    return dot / (na * nb)
