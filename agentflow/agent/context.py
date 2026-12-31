"""上下文预算：按 token 裁剪而不是按条数，并保证 tool_call / tool_result 不被拆散。"""

from __future__ import annotations

from langchain_core.messages import BaseMessage, SystemMessage, ToolMessage

from .guard import estimate_tokens


def message_text(message: BaseMessage) -> str:
    content = message.content
    if isinstance(content, str):
        return content
    return str(content)


def count_tokens(messages: list[BaseMessage]) -> int:
    return sum(estimate_tokens(message_text(m)) for m in messages)


def fit_history(messages: list[BaseMessage], budget_tokens: int) -> tuple[list[BaseMessage], int, bool]:
    """返回 (裁剪后的消息, 丢弃条数, 是否发生压缩)。

    策略：系统提示永远保留；对话部分从最近往前装填，装不下就停；
    若切点落在工具结果上，向前补最多 2 条，避免模型看到"无源"的工具输出。
    """
    if not messages:
        return messages, 0, False
    total = count_tokens(messages)
    if total <= budget_tokens:
        return list(messages), 0, False

    system = [m for m in messages if isinstance(m, SystemMessage)]
    convo = [m for m in messages if not isinstance(m, SystemMessage)]
    budget = max(0, budget_tokens - count_tokens(system))

    kept_rev: list[BaseMessage] = []
    used = 0
    for message in reversed(convo):
        cost = estimate_tokens(message_text(message))
        if kept_rev and used + cost > budget:
            break
        kept_rev.append(message)
        used += cost

    start = len(convo) - len(kept_rev)
    expanded = 0
    while start > 0 and isinstance(convo[start], ToolMessage) and expanded < 2:
        start -= 1
        expanded += 1
    kept = convo[start:]

    dropped = len(convo) - len(kept)
    if dropped <= 0:
        return list(messages), 0, False
    notice = SystemMessage(content=f"【上下文压缩】已省略较早的 {dropped} 条消息，"
                                   "保留最近的消息与工具结果；更早的事实以长期记忆为准。")
    return system + [notice] + kept, dropped, True
