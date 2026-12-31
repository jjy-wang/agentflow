"""query 入口治理：持久化、embedding、prompt 三处必须用同一份文本。"""

from __future__ import annotations

import re

_ZERO_WIDTH = dict.fromkeys(map(ord, "\u200b\u200c\u200d\u2060\ufeff\u00ad"), None)
_WHITESPACE = re.compile(r"[ \t\r\f\v]+")
_BLANK_LINES = re.compile(r"\n{3,}")


def normalize_query(raw: str, max_chars: int = 8000) -> str:
    """清零宽字符、压缩空白、按 code point 截断（不截半个字符）。"""
    text = (raw or "").translate(_ZERO_WIDTH)
    text = text.replace("\u3000", " ")
    text = _WHITESPACE.sub(" ", text)
    text = _BLANK_LINES.sub("\n\n", text).strip()
    if len(text) > max_chars:
        text = text[:max_chars]
    return text
