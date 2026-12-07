#!/usr/bin/env python3
"""Download the third-party test networks that are not shipped; see powermodelconverter.fetch_data."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from powermodelconverter.fetch_data import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
