import os
import time
from pathlib import Path

LAKE = Path(os.environ.get("LAKE_DIR", "lake"))


def write_metrics(step: str, rows: int, started: float) -> None:
    """Prometheus textfile-collector output."""
    d = LAKE / "metrics"
    d.mkdir(parents=True, exist_ok=True)
    now = time.time()
    (d / f"{step}.prom").write_text(
        f"# TYPE lakehouse_rows_processed gauge\n"
        f'lakehouse_rows_processed{{step="{step}"}} {rows}\n'
        f"# TYPE lakehouse_step_duration_seconds gauge\n"
        f'lakehouse_step_duration_seconds{{step="{step}"}} {now - started:.3f}\n'
        f"# TYPE lakehouse_last_success_timestamp gauge\n"
        f'lakehouse_last_success_timestamp{{step="{step}"}} {int(now)}\n'
    )
