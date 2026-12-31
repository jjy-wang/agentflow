-- AgentFlow 初始化。{dim} 由运行时按 AGENTFLOW_EMBEDDING_DIM 替换。
CREATE TABLE IF NOT EXISTS t_run (
    id                TEXT PRIMARY KEY,
    tenant_id         BIGINT      NOT NULL,
    session_id        TEXT,
    query             TEXT        NOT NULL,
    model             TEXT        NOT NULL,
    status            TEXT        NOT NULL,
    state_json        JSONB       NOT NULL DEFAULT '{}'::jsonb,
    error_code        TEXT,
    event_seq         BIGINT      NOT NULL DEFAULT 0,
    prompt_tokens     INT         NOT NULL DEFAULT 0,
    completion_tokens INT         NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_run_tenant_created ON t_run (tenant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_run_status ON t_run (status);

CREATE TABLE IF NOT EXISTS t_run_event (
    run_id     TEXT        NOT NULL,
    seq        BIGINT      NOT NULL,
    type       TEXT        NOT NULL,
    payload    JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, seq)
);

CREATE TABLE IF NOT EXISTS t_tool_invocation (
    run_id       TEXT        NOT NULL,
    tool_call_id TEXT        NOT NULL,
    tool_name    TEXT        NOT NULL,
    result       JSONB,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, tool_call_id)
);

CREATE TABLE IF NOT EXISTS t_approval (
    id         TEXT        PRIMARY KEY,
    run_id     TEXT        NOT NULL,
    step_index INT         NOT NULL,
    tool_name  TEXT        NOT NULL,
    args       JSONB       NOT NULL,
    status     TEXT        NOT NULL DEFAULT 'PENDING',
    decided_by TEXT,
    decided_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (run_id, step_index)
);
CREATE INDEX IF NOT EXISTS idx_approval_status ON t_approval (status);

CREATE TABLE IF NOT EXISTS t_memory (
    id           BIGSERIAL   PRIMARY KEY,
    tenant_id    BIGINT      NOT NULL,
    session_id   TEXT,
    content      TEXT        NOT NULL,
    content_hash TEXT        NOT NULL,
    embedding    vector({dim}) NOT NULL,
    weight       DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, content_hash)
);
