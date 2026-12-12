"""Make client code of the addon importable.

'ayon_core' must be importable too, e.g. by 'PYTHONPATH'.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "client"))
