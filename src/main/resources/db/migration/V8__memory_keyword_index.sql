-- 关键词兜底召回的索引支持。
-- 背景：向量召回为空时会退化为 content ILIKE '%kw%'，没有索引就是租户内全表扫描；
-- 数据量上来后这条兜底路径会变成慢查询，把"兜底"变成"拖垮"。
-- pg_trgm 的 GIN 索引可以加速 ILIKE '%x%' 这类前后模糊匹配。
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE INDEX IF NOT EXISTS idx_memory_content_trgm ON t_memory
    USING gin (content gin_trgm_ops);
