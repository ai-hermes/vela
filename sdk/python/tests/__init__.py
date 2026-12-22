"""Test package; ensures the SDK root is importable when discovery starts in tests/."""

import sys
from pathlib import Path

_SDK_ROOT = str(Path(__file__).resolve().parents[1])
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)
