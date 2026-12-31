"""极简指标采集：不引第三方依赖，直接输出 Prometheus 文本格式。

只统计低基数标签（status / ok），runId、tenantId 这类高基数维度一律不进指标，
需要按 run 追踪的走事件流与日志。
"""

from __future__ import annotations

import threading
import time
from collections import defaultdict
from contextlib import contextmanager

DEFAULT_BUCKETS = (0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)


class Metrics:
    def __init__(self) -> None:
        self._counters: dict[tuple, float] = defaultdict(float)
        self._hists: dict[tuple, dict] = {}
        self._lock = threading.Lock()

    @staticmethod
    def _key(name: str, labels: dict | None) -> tuple:
        return (name, tuple(sorted((labels or {}).items())))

    def inc(self, name: str, labels: dict | None = None, value: float = 1.0) -> None:
        with self._lock:
            self._counters[self._key(name, labels)] += value

    def observe(self, name: str, value: float, labels: dict | None = None,
                buckets: tuple[float, ...] = DEFAULT_BUCKETS) -> None:
        key = self._key(name, labels)
        with self._lock:
            entry = self._hists.get(key)
            if entry is None:
                entry = {"buckets": {b: 0 for b in buckets}, "sum": 0.0, "count": 0,
                         "edges": buckets}
                self._hists[key] = entry
            entry["sum"] += value
            entry["count"] += 1
            for edge in entry["edges"]:
                if value <= edge:
                    entry["buckets"][edge] += 1

    @contextmanager
    def timer(self, name: str, labels: dict | None = None,
              buckets: tuple[float, ...] = DEFAULT_BUCKETS):
        started = time.perf_counter()
        try:
            yield
        finally:
            self.observe(name, time.perf_counter() - started, labels, buckets)

    def render(self) -> str:
        lines: list[str] = []
        with self._lock:
            grouped: dict[str, list[str]] = defaultdict(list)
            for (name, labels), value in self._counters.items():
                grouped[name].append(_line(name, dict(labels), _fmt(value)))
            for (name, labels), entry in self._hists.items():
                label_map = dict(labels)
                for edge in entry["edges"]:
                    grouped[name].append(
                        _line(name + "_bucket", _merge(label_map, {"le": _fmt(edge)}),
                              str(entry["buckets"][edge])))
                grouped[name].append(
                    _line(name + "_bucket", _merge(label_map, {"le": "+Inf"}),
                          str(entry["count"])))
                grouped[name].append(_line(name + "_sum", label_map, _fmt(entry["sum"])))
                grouped[name].append(_line(name + "_count", label_map, str(entry["count"])))
            for name, samples in sorted(grouped.items()):
                kind = "histogram" if name in self._hist_names() else "counter"
                lines.append(f"# TYPE {name} {kind}")
                lines.extend(samples)
        return "\n".join(lines) + "\n"

    def _hist_names(self) -> set[str]:
        return {name for name, _ in self._hists}


def _fmt(value: float) -> str:
    return f"{value:.6f}".rstrip("0").rstrip(".") if isinstance(value, float) else str(value)


def _labels(labels: dict | None) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{v}"' for k, v in labels.items())
    return "{" + inner + "}"


def _merge(labels: dict | None, extra: dict) -> dict:
    merged = dict(labels or {})
    merged.update(extra)
    return merged


def _line(name: str, labels: dict | None, value: str) -> str:
    return f"{name}{_labels(labels)} {value}"
