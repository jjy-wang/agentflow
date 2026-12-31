"""工具注册表与内置工具。

约定：工具用 pydantic 模型声明参数 → 自动生成 JSON Schema 下发给模型；
风险等级决定是否需要人工审批；handler 统一签名 `(args, ctx) -> dict`。
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Awaitable, Callable

from pydantic import BaseModel, Field

if TYPE_CHECKING:  # 避免运行期循环依赖
    from ..memory.service import MemoryService

LOW = "LOW"
HIGH = "HIGH"


class ToolError(Exception):
    """业务级失败：会被转成 Observation 回灌，而不是让 run 直接失败。"""


@dataclass
class ToolContext:
    run_id: str
    tenant_id: int
    session_id: str | None
    memory: "MemoryService"


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    args_model: type[BaseModel]
    handler: Callable[[Any, ToolContext], Awaitable[Any]]
    risk: str = LOW

    def parameters(self) -> dict:
        schema = self.args_model.model_json_schema()
        schema.pop("title", None)
        return schema

    def to_openai_tool(self) -> dict:
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.parameters(),
            },
        }

    def render(self) -> str:
        """稳定前缀里的工具声明：键排序，保证字节级可复现。"""
        return json.dumps(self.to_openai_tool(), ensure_ascii=False, sort_keys=True)


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, ToolSpec] = {}

    def register(self, spec: ToolSpec) -> None:
        if spec.name in self._tools:
            raise ValueError(f"工具重复注册：{spec.name}")
        self._tools[spec.name] = spec

    def get(self, name: str) -> ToolSpec | None:
        return self._tools.get(name)

    def specs(self) -> list[ToolSpec]:
        return list(self._tools.values())

    def names(self) -> list[str]:
        return sorted(self._tools)


# ---------------- 内置数据源（演示用，替换为真实 DAO 即可） ----------------

ASSETS: list[dict[str, Any]] = [
    {"id": "asset-001", "ip": "10.0.0.1", "hostname": "web-prod-01",
     "owner": "支付", "status": "ONLINE", "os": "CentOS 7"},
    {"id": "asset-002", "ip": "10.0.0.2", "hostname": "db-prod-01",
     "owner": "支付", "status": "ONLINE", "os": "Ubuntu 22.04"},
    {"id": "asset-003", "ip": "10.0.1.7", "hostname": "web-test-03",
     "owner": "风控", "status": "OFFLINE", "os": "CentOS 7"},
]

VULNS: list[dict[str, Any]] = [
    {"id": "vuln-001", "asset_id": "asset-001", "cve": "CVE-2021-44228",
     "severity": "CRITICAL", "title": "Log4j2 远程代码执行"},
    {"id": "vuln-002", "asset_id": "asset-002", "cve": "CVE-2022-0778",
     "severity": "HIGH", "title": "OpenSSL 无限循环"},
    {"id": "vuln-003", "asset_id": "asset-003", "cve": "CVE-2023-1234",
     "severity": "MEDIUM", "title": "弱口令风险"},
]

_DELETED: set[str] = set()


def reset_demo_data() -> None:
    """测试用：恢复内置数据源的初始状态。"""
    _DELETED.clear()


# ---------------- 参数模型 ----------------

class AssetSearchArgs(BaseModel):
    query: str = Field(description="检索关键词：IP、主机名或业务线")
    limit: int = Field(3, ge=1, le=20, description="返回条数上限")


class AssetDetailArgs(BaseModel):
    asset_id: str = Field(description="资产 ID，如 asset-001")


class VulnSearchArgs(BaseModel):
    keyword: str = Field(description="漏洞关键词：CVE、标题或资产 ID")
    severity: str | None = Field(None, description="严重等级过滤：CRITICAL/HIGH/MEDIUM")


class ReportGenerateArgs(BaseModel):
    title: str = Field(description="报告标题")
    asset_ids: list[str] = Field(default_factory=list, description="纳入报告的资产 ID 列表")


class AssetDeleteArgs(BaseModel):
    asset_id: str = Field(description="要下线的资产 ID")


class MemoryRecallArgs(BaseModel):
    query: str = Field(description="要回忆的内容")
    top_k: int = Field(5, ge=1, le=20, description="召回条数")


class MemoryWriteArgs(BaseModel):
    content: str = Field(description="要写入长期记忆的事实，一句话说清")
    tags: list[str] = Field(default_factory=list, description="标签，便于后续过滤")


# ---------------- handler ----------------

async def _asset_search(args: AssetSearchArgs, ctx: ToolContext) -> dict:
    keyword = args.query.strip().lower()
    hits = [
        asset for asset in ASSETS
        if asset["id"] not in _DELETED
        and (keyword in asset["ip"].lower() or keyword in asset["hostname"].lower()
             or keyword in asset["owner"].lower() or keyword in asset["id"].lower())
    ]
    return {"total": len(hits), "items": hits[: args.limit]}


async def _asset_detail(args: AssetDetailArgs, ctx: ToolContext) -> dict:
    if args.asset_id in _DELETED:
        raise ToolError(f"资产已下线：{args.asset_id}")
    for asset in ASSETS:
        if asset["id"] == args.asset_id:
            vulns = [v for v in VULNS if v["asset_id"] == asset["id"]]
            return {**asset, "vuln_count": len(vulns)}
    raise ToolError(f"资产不存在：{args.asset_id}")


async def _vuln_search(args: VulnSearchArgs, ctx: ToolContext) -> dict:
    keyword = args.keyword.strip().lower()
    hits = [
        vuln for vuln in VULNS
        if keyword in vuln["cve"].lower() or keyword in vuln["title"].lower()
        or keyword in vuln["asset_id"].lower()
    ]
    if args.severity:
        hits = [v for v in hits if v["severity"] == args.severity.upper()]
    return {"total": len(hits), "items": hits[:10]}


async def _report_generate(args: ReportGenerateArgs, ctx: ToolContext) -> dict:
    if not args.asset_ids:
        raise ToolError("asset_ids 不能为空，否则报告没有对象")
    unknown = [aid for aid in args.asset_ids if aid not in {a["id"] for a in ASSETS}]
    if unknown:
        raise ToolError(f"存在未知资产：{unknown}")
    return {
        "report_id": f"rpt-{uuid.uuid4().hex[:8]}",
        "title": args.title,
        "asset_count": len(args.asset_ids),
        "status": "GENERATED",
    }


async def _asset_delete(args: AssetDeleteArgs, ctx: ToolContext) -> dict:
    if args.asset_id not in {a["id"] for a in ASSETS}:
        raise ToolError(f"资产不存在：{args.asset_id}")
    already = args.asset_id in _DELETED
    _DELETED.add(args.asset_id)
    return {"asset_id": args.asset_id, "deleted": 0 if already else 1,
            "idempotent": already}


async def _memory_recall(args: MemoryRecallArgs, ctx: ToolContext) -> dict:
    items = await ctx.memory.recall(ctx.tenant_id, args.query, args.top_k)
    return {"total": len(items),
            "items": [{"content": item.content, "similarity": round(item.similarity, 3)}
                      for item in items]}


async def _memory_write(args: MemoryWriteArgs, ctx: ToolContext) -> dict:
    written = await ctx.memory.write(ctx.tenant_id, ctx.session_id, args.content, args.tags)
    return {"written": written, "deduplicated": not written}


# ---------------- 组装 ----------------

def build_registry() -> ToolRegistry:
    registry = ToolRegistry()
    for spec in (
        ToolSpec("asset_search", "按 IP / 主机名 / 业务线检索资产", AssetSearchArgs, _asset_search),
        ToolSpec("asset_detail", "查询单台资产详情及其漏洞数", AssetDetailArgs, _asset_detail),
        ToolSpec("vuln_search", "检索漏洞，可按严重等级过滤", VulnSearchArgs, _vuln_search),
        ToolSpec("report_generate", "按资产列表生成风险报告", ReportGenerateArgs, _report_generate),
        ToolSpec("asset_delete", "下线一台资产（高风险，需人工审批）", AssetDeleteArgs,
                 _asset_delete, risk=HIGH),
        ToolSpec("memory_recall", "从长期记忆召回相关事实", MemoryRecallArgs, _memory_recall),
        ToolSpec("memory_write", "把一条事实写入长期记忆", MemoryWriteArgs, _memory_write),
    ):
        registry.register(spec)
    return registry
