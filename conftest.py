"""Pytest bootstrap: make the stdlib-only ``src`` layout importable.

The documented runners set ``PYTHONPATH=src`` (see RUNNING.md); this conftest keeps
``python -m pytest`` working from the repository root without that environment
variable.  It has no effect on the documented ``unittest discover`` invocation.
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
