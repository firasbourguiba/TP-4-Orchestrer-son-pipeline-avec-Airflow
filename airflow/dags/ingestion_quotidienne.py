"""ingestion_quotidienne — le pipeline des séances 1 à 3, orchestré.

Chaque jour à minuit UTC, pour l'intervalle de la veille :
    oracle_disponible  ->  extraire (x lieux)  ->  valider (x lieux)  ->  charger_staging
                        ->  y_a_t_il_des_donnees ?  ->  transformer_integration  ->  construire_mart  ->  rapport
                                                   ->  rien_a_charger            ->  rapport

Ce que ce fichier NE contient PAS : la logique métier. Les appels d'API, la validation, les INSERT, le SQL
sont dans le dépôt m1-ingestion (monté dans /opt/airflow/m1-ingestion). Le DAG dit QUAND et DANS QUEL ORDRE.
"""
import json
import logging
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import Variable, dag, task
from airflow.providers.standard.operators.empty import EmptyOperator

log = logging.getLogger(__name__)
DATA_DIR = Path("/opt/airflow/data")


# ---------------------------------------------------------------- callbacks : ce qui se passe quand ça casse
def alerte_echec(context):
    """Appelé par Airflow quand une tâche échoue pour de bon (après ses retries).
    Ici on écrit une ligne dans un fichier ; en séance 5 ce sera une alerte Slack ou mail."""
    ti = context["task_instance"]
    ligne = (f"{pendulum.now('UTC').isoformat()} ÉCHEC dag={ti.dag_id} task={ti.task_id} "
             f"run={context['run_id']} tentative={ti.try_number} erreur={context.get('exception')!r}\n")
    (DATA_DIR / "alertes.log").open("a").write(ligne)
    log.error(ligne)


default_args = {
    "owner": "m1",
    "retries": 3,                                   # une panne passagère ne doit pas réveiller quelqu'un
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,              # 30 s, 60 s, 120 s
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=10),     # une tâche qui pend n'est pas une tâche qui travaille
    "on_failure_callback": alerte_echec,
}


@dag(
    dag_id="ingestion_quotidienne",
    description="Open-Meteo -> staging -> integration -> mart, une fois par jour",
    schedule="@daily",                              # chaque run couvre l'intervalle [J, J+1) et tourne à J+1 00:00 UTC
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,                                  # les jours passés se rattrapent par un backfill explicite, pas tout seuls
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),              # le remplaçant du SLA d'Airflow 2 (voir aussi Deadline Alerts, 3.1+)
    default_args=default_args,
    tags=["m1", "ingestion"],
)
def ingestion_quotidienne():

    # ------------------------------------------------------------ 1. attendre que la base réponde (sensor)
    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def oracle_disponible() -> bool:
        """Un sensor en mode reschedule libère le worker entre deux essais : il ne bloque personne."""
        import oracledb
        from ingest.db import connect
        try:
            with connect() as conn, conn.cursor() as cur:
                cur.execute("SELECT 1 FROM dual")
            return True
        except oracledb.Error as exc:
            log.warning("Oracle ne répond pas encore : %s", exc)
            return False

    # ------------------------------------------------------------ 2. extraire, un lieu à la fois (dynamic task mapping)
    @task
    def lieux() -> list[dict]:
        """La liste des lieux vient d'une Variable Airflow : on l'édite dans l'interface, pas dans le code."""
        lieux = Variable.get("meteo_lieux", deserialize_json=True)
        return [{"lieu": nom, "lat": lat, "lon": lon} for nom, (lat, lon) in lieux.items()]

    @task
    def extraire(lieu: dict, **context) -> str:
        """Appelle l'API pour LA JOURNÉE DE L'INTERVALLE LOGIQUE, pas pour aujourd'hui.
        Relancer ce run dans six mois redonnera les données du même jour : c'est ce qui rend le backfill possible."""
        import requests
        from ingest.meteo_hourly import fetch_day

        if Variable.get("simulate_failure", default="false").lower() == "true":
            raise RuntimeError("Panne simulée par l'enseignant (Variable simulate_failure=true)")

        jour = context["data_interval_start"].date()
        items = fetch_day(requests.Session(), lieu["lieu"], lieu["lat"], lieu["lon"], jour)
        out = DATA_DIR / "ingestion_quotidienne" / jour.isoformat() / f"{lieu['lieu']}.raw.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(items))
        log.info("%s %s : %d observations horaires", lieu["lieu"], jour, len(items))
        return str(out)                              # XCom = un chemin, jamais les données elles-mêmes

    # ------------------------------------------------------------ 3. valider, un lieu à la fois
    @task
    def valider(raw_path: str) -> dict:
        from ingest.validate import split_valid
        items = json.loads(Path(raw_path).read_text())
        valid, rejects = split_valid(items)
        base = raw_path.removesuffix(".raw.json")
        Path(f"{base}.valid.json").write_text(json.dumps(valid))
        Path(f"{base}.rejects.json").write_text(json.dumps([{"obj": o, "reason": r} for o, r in rejects]))
        return {"valid": f"{base}.valid.json", "rejects": f"{base}.rejects.json",
                "n_valid": len(valid), "n_rejects": len(rejects)}

    # ------------------------------------------------------------ 4. charger staging, en une fois
    @task
    def charger_staging(resultats: list[dict], **context) -> dict:
        from ingest.db import connect
        from ingest.meteo import store_rejects
        from ingest.meteo_hourly import SOURCE, URL
        from ingest.store import store_items

        run_id = context["run_id"]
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
        log.info("staging : %s", total)
        return total

    # ------------------------------------------------------------ 5. brancher : transformer, ou ne rien faire
    @task.branch
    def y_a_t_il_des_donnees(total: dict) -> str:
        return "transformer_integration" if total["inseres"] > 0 else "rien_a_charger"

    @task
    def transformer_integration() -> int:
        from transform.run import run
        return run("integration", "/opt/airflow/m1-ingestion/transform/integration_meteo.sql")

    @task
    def construire_mart() -> int:
        from transform.run import run
        return run("mart", "/opt/airflow/m1-ingestion/transform/mart_temperature_jour.sql")

    rien_a_charger = EmptyOperator(task_id="rien_a_charger")

    @task(trigger_rule="none_failed_min_one_success")
    def rapport(total: dict, **context):
        log.info("run %s, intervalle %s -> %s : %s", context["run_id"],
                 context["data_interval_start"], context["data_interval_end"], total)

    # ------------------------------------------------------------ le graphe
    ok = oracle_disponible()
    bruts = extraire.expand(lieu=lieux())                 # une tâche par lieu, décidée à l'exécution
    valides = valider.expand(raw_path=bruts)
    total = charger_staging(valides)
    choix = y_a_t_il_des_donnees(total)
    integ = transformer_integration()
    mart = construire_mart()
    fin = rapport(total)

    ok >> bruts
    choix >> [integ, rien_a_charger]
    integ >> mart >> fin
    rien_a_charger >> fin


ingestion_quotidienne()
