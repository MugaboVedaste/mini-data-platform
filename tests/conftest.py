"""Make the dags/ folder importable, the same way Airflow sees it (PYTHONPATH)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
