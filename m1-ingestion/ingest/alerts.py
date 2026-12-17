"""Alerte d'échec : une ligne dans data/alertes.log (en séance 5 : Slack ou mail)."""
from datetime import datetime, timezone

from ingest.pipeline import DATA_DIR


def format_alert(dag_id: str, task_id: str, run_id: str, try_number: int, exception) -> str:
    return (f"{datetime.now(timezone.utc).isoformat()} ÉCHEC dag={dag_id} task={task_id} "
            f"run={run_id} tentative={try_number} erreur={exception!r}\n")


def write_alert(line: str, data_dir=DATA_DIR) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    with (data_dir / "alertes.log").open("a", encoding="utf-8") as f:
        f.write(line)
