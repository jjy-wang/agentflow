"""入口：`python -m agentflow.main` 或 `uvicorn agentflow.api.app:app`。"""

from __future__ import annotations

import logging

import uvicorn

from .api.app import create_app
from .config import get_settings


def main() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    uvicorn.run(create_app(settings), host="0.0.0.0", port=8080, log_level="info")


if __name__ == "__main__":
    main()
