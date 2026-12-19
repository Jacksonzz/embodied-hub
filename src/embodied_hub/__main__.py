"""支持 `python -m embodied_hub` 直接调用统一 CLI。"""
from __future__ import annotations

from embodied_hub.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
