import json
from datetime import date

import requests
import responses

from ingest.alerts import format_alert, write_alert
from ingest.meteo_hourly import URL
from ingest.pipeline import extract_day, validate_file


@responses.activate
def test_extract_day_envoie_le_jour_demande_et_ecrit_un_fichier(tmp_path):
    responses.get(URL, json={"latitude": 1, "longitude": 2, "hourly": {
        "time": ["2026-12-05T00:00"], "temperature_2m": [4.0], "wind_speed_10m": [9.0]}})
    path = extract_day({"lieu": "paris", "lat": 48.85, "lon": 2.35}, date(2026, 12, 5), tmp_path)
    assert responses.calls[0].request.params["start_date"] == "2026-12-05"
    assert path.replace("\\", "/").endswith("2026-12-05/paris.raw.json")
    assert json.loads(open(path).read())[0]["external_id"] == "paris@2026-12-05T00:00"


def test_validate_file_compte_valides_et_rejets(tmp_path):
    raw = tmp_path / "paris.raw.json"
    ok = {"lieu": "paris", "latitude": 48.85, "longitude": 2.35, "external_id": "paris@2026-12-05T00:00",
          "current": {"time": "2026-12-05T00:00", "temperature_2m": 4.0, "wind_speed_10m": 9.0}}
    ko = {**ok, "external_id": "paris@2026-12-05T01:00", "current": {**ok["current"], "temperature_2m": None}}
    raw.write_text(json.dumps([ok, ko]))
    res = validate_file(str(raw))
    assert (res["n_valid"], res["n_rejects"]) == (1, 1)


def test_alerte_contient_dag_tache_run_essai_exception(tmp_path):
    write_alert(format_alert("pipeline_meteo", "extraire", "run1", 4, RuntimeError("boom")), tmp_path)
    ligne = (tmp_path / "alertes.log").read_text(encoding="utf-8")
    for morceau in ("dag=pipeline_meteo", "task=extraire", "run=run1", "tentative=4", "boom"):
        assert morceau in ligne


def test_jour_du_run_intervalle_ou_veille_du_run_manuel():
    from datetime import datetime, timezone
    from ingest.pipeline import jour_du_run
    t = datetime(2026, 12, 17, 11, 31, tzinfo=timezone.utc)
    assert jour_du_run(datetime(2026, 12, 10, tzinfo=timezone.utc), t) == date(2026, 12, 10)
    assert jour_du_run(None, t) == date(2026, 12, 16)
