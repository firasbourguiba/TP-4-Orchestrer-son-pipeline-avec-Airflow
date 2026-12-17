"""pipeline_meteo — Open-Meteo -> staging -> integration -> mart, chaque jour pour l'intervalle de la veille.

oracle_disponible -> lieux -> extraire (x lieu) -> valider (x lieu) -> charger_staging -> y_a_t_il_des_donnees
    -> transformer_integration -> construire_mart -> rapport
    -> rien_a_charger -> rapport

Aucune logique métier ici : les tâches importent ingest/ et transform/ (dans les tâches, jamais au niveau du module).
"""
import logging
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Variable, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

log = logging.getLogger(__name__)


def alerte_echec(context):
    """Appelé quand une tâche échoue pour de bon, après ses retries."""
    from ingest.alerts import format_alert, write_alert
    ti = context["task_instance"]
    line = format_alert(ti.dag_id, ti.task_id, context["run_id"], ti.try_number, context.get("exception"))
    write_alert(line)
    log.error(line)


default_args = {
    "owner": "m1",
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": alerte_echec,
}


@dag(
    dag_id="pipeline_meteo",
    # chaque run couvre l'intervalle [J, J+1) et tourne à J+1 00:00 UTC (un simple "@daily" donne en Airflow 3 un run sans intervalle)
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=default_args,
    tags=["m1", "tp4", "meteo"],
)
def pipeline_meteo():

    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def oracle_disponible() -> bool:
        import oracledb
        from ingest.db import connect
        try:
            with connect() as conn, conn.cursor() as cur:
                cur.execute("SELECT 1 FROM dual")
            return True
        except oracledb.Error as exc:
            log.warning("Oracle ne répond pas encore : %s", exc)
            return False

    @task
    def lieux() -> list[dict]:
        cfg = Variable.get("meteo_config", deserialize_json=True)
        return [{"lieu": nom, "lat": lat, "lon": lon} for nom, (lat, lon) in cfg["lieux"].items()]

    @task
    def extraire(lieu: dict, **context) -> str:
        from ingest.pipeline import extract_day, jour_du_run
        if Variable.get("simulate_failure", default="false").lower() == "true":
            raise RuntimeError("Panne simulée (Variable simulate_failure=true)")
        jour = jour_du_run(context.get("data_interval_start"), context["dag_run"].run_after)   # jamais now()
        log.info("extraction de %s pour le jour %s", lieu["lieu"], jour)
        return extract_day(lieu, jour)

    @task
    def valider(raw_path: str) -> dict:
        from ingest.pipeline import validate_file
        return validate_file(raw_path)

    @task
    def charger_staging(resultats: list[dict], **context) -> dict:
        from ingest.pipeline import load_staging
        total = load_staging(resultats, context["run_id"])
        log.info("staging : %s", total)
        return total

    @task.branch
    def y_a_t_il_des_donnees(total: dict) -> str:
        return "transformer_integration" if total["inseres"] > 0 else "rien_a_charger"

    @task
    def transformer_integration() -> None:
        from transform.run import run
        run("integration", "/opt/airflow/m1-ingestion/transform/integration_meteo.sql")

    @task
    def construire_mart() -> None:
        from transform.run import run
        run("mart", "/opt/airflow/m1-ingestion/transform/mart_temperature_jour.sql")

    rien_a_charger = EmptyOperator(task_id="rien_a_charger")

    @task(trigger_rule="none_failed_min_one_success")
    def rapport(total: dict, **context):
        log.info("run %s, intervalle %s -> %s : %s", context["run_id"],
                 context.get("data_interval_start"), context.get("data_interval_end"), total)

    ok = oracle_disponible()
    bruts = extraire.expand(lieu=lieux())
    total = charger_staging(valider.expand(raw_path=bruts))
    choix = y_a_t_il_des_donnees(total)
    integ, mart, fin = transformer_integration(), construire_mart(), rapport(total)

    ok >> bruts
    choix >> [integ, rien_a_charger]
    integ >> mart >> fin
    rien_a_charger >> fin


pipeline_meteo()
