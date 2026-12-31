from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """全部配置走环境变量，前缀 AGENTFLOW_，也可写在 .env。"""

    model_config = SettingsConfigDict(env_prefix="AGENTFLOW_", env_file=".env", extra="ignore")

    app_name: str = "AgentFlow"
    # pg：生产默认；local：无中间件，用于测试与本地演示
    store: Literal["pg", "local"] = "pg"
    database_url: str = "postgresql://agentflow:agentflow@localhost:5432/agentflow"
    redis_url: str | None = "redis://localhost:6379/0"
    # "key:tenant_id,key:tenant_id"
    api_keys: str = "demo-key-123456:1"

    # ---- 循环守卫（五道闸）----
    max_steps: int = 12
    max_tool_calls: int = 8
    max_wall_clock_ms: int = 120_000
    token_budget: int = 32_000
    repeat_limit: int = 2
    protocol_retries: int = 2
    step_timeout_s: float = 60.0

    # ---- 工具执行 ----
    tool_max_concurrency: int = 4
    tool_timeout_s: float = 10.0
    fast_path_enabled: bool = True

    # ---- 上下文预算 ----
    context_budget_tokens: int = 32_000
    history_ratio: float = 0.45
    compressor_trigger_ratio: float = 0.90
    summary_max_tokens: int = 500

    # ---- 记忆 ----
    embedding_provider: Literal["hashing", "openai"] = "hashing"
    embedding_dim: int = 256
    recall_threshold: float = 0.75
    recall_top_k: int = 5
    candidate_multiplier: int = 3
    weight_lambda: float = 0.01
    keyword_fallback: bool = True
    memory_pre_retrieval_top_k: int = 3

    # ---- 模型 ----
    llm_provider: Literal["mock", "openai"] = "mock"
    llm_model: str = "mock-large"
    llm_api_key: str | None = None
    llm_base_url: str | None = None
    llm_temperature: float = 0.0

    # ---- 审批 ----
    approval_timeout_minutes: int = 30
    approval_check_interval_seconds: float = 30.0

    # ---- 平台治理 ----
    quota_per_minute: int = 0            # 单租户每分钟请求数，0 = 关闭
    idempotency_ttl_seconds: int = 86_400

    # ---- 事件 ----
    event_hot_limit: int = 500
    event_ttl_seconds: int = 1800

    @property
    def api_key_map(self) -> dict[str, int]:
        mapping: dict[str, int] = {}
        for item in self.api_keys.split(","):
            item = item.strip()
            if not item:
                continue
            key, _, tenant = item.partition(":")
            mapping[key] = int(tenant or 1)
        return mapping


@lru_cache
def get_settings() -> Settings:
    return Settings()
