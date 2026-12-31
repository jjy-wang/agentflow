"""离线召回评估 CLI：打印两套候选窗口策略的 Recall@5 / Precision@5。"""

from __future__ import annotations

import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from agentflow.memory.evaluate import run_eval


def main() -> None:
    print(json.dumps(run_eval(), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
