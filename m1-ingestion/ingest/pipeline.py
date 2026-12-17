"""Les étapes du pipeline météo, sans Airflow : le DAG ne fait que les appeler.

Chaque fonction prend ses entrées en paramètre (dont le JOUR) et ne regarde jamais l'horloge :
rejouer le 10 décembre dans six mois redonne le 10 décembre.
"""
import json
import os
from datetime import date, timedelta
from pathlib import Path

DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))


def extract_day(lieu: dict, jour: date, data_dir: Path = DATA_DIR) -> str:
    """Appelle l'API pour `jour`, écrit les observations dans un fichier, renvoie son chemin (c'est ce que XCom porte)."""
    import requests
    from ingest.meteo_hourly import fetch_day

    items = fetch_day(requests.Session(), lieu["lieu"], lieu["lat"], lieu["lon"], jour)
    out = data_dir / "pipeline_meteo" / jour.isoformat() / f"{lieu['lieu']}.raw.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(items))
    return str(out)


def validate_file(raw_path: str) -> dict:
    """Sépare valides et rejets d'un fichier brut ; renvoie les chemins et les compteurs."""
    from ingest.validate import split_valid

    valid, rejects = split_valid(json.loads(Path(raw_path).read_text()))
    base = raw_path.removesuffix(".raw.json")
    Path(f"{base}.valid.json").write_text(json.dumps(valid))
    Path(f"{base}.rejects.json").write_text(json.dumps([{"obj": o, "reason": r} for o, r in rejects]))
    return {"valid": f"{base}.valid.json", "rejects": f"{base}.rejects.json",
            "n_valid": len(valid), "n_rejects": len(rejects)}


def load_staging(resultats: list[dict], run_id: str) -> dict:
    """Charge tous les fichiers validés en staging. Idempotent : hash + UNIQUE attrapent les doublons."""
    from ingest.db import connect
    from ingest.meteo import store_rejects
    from ingest.meteo_hourly import SOURCE, URL
    from ingest.store import store_items

    total = {"inseres": 0, "doublons": 0, "rejetes": 0}
    with connect() as conn:
        for r in resultats:
            valid = json.loads(Path(r["valid"]).read_text())
            rejects = [(x["obj"], x["reason"]) for x in json.loads(Path(r["rejects"]).read_text())]
            ins, dup = store_items(conn, "meteo_raw", SOURCE, URL, valid, id_field="external_id", run_id=run_id)
            store_rejects(conn, rejects, run_id)
            total["inseres"] += ins
            total["doublons"] += dup
            total["rejetes"] += len(rejects)
    return total


def jour_du_run(data_interval_start, run_after) -> date:
    """Le jour que couvre un run. Run planifié ou backfill : le début de son intervalle logique.
    Run manuel (Airflow 3 : pas d'intervalle) : la veille de `run_after`, fixé à la création du run,
    donc un Clear rejoue le même jour même des heures plus tard."""
    if data_interval_start is not None:
        return data_interval_start.date()
    return (run_after - timedelta(days=1)).date()
