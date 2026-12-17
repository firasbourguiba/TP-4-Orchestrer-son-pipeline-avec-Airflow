# Airflow – séance 4

```
cp .env.example .env                       # AIRFLOW_UID=50000 (Linux : echo "AIRFLOW_UID=$(id -u)" > .env)
docker compose up airflow-init             # une fois : migrations + utilisateur airflow/airflow
docker compose up -d                       # api-server, scheduler, dag-processor, triggerer
docker compose ps                          # tout en healthy après ~1 min
```

Interface : http://localhost:8080 (airflow / airflow). Oracle doit tourner (`docker start oracle-free`).

| Dossier / fichier | Rôle |
| --- | --- |
| dags/ingestion_quotidienne.py | le pipeline des séances 1-3, orchestré : sensor, extraction par lieu (mapping dynamique), validation, chargement, branchement, transformation, mart, rapport |
| ../m1-ingestion | monté dans le conteneur et mis dans PYTHONPATH : le DAG importe ingest.* et transform.* |
| data/ | fichiers intermédiaires (raw / valid / rejects par jour et par lieu) et alertes.log écrit par le callback d'échec |
| logs/ | logs des tâches (aussi visibles dans l'interface) |

Commandes utiles (via le profil debug) :

```
docker compose run --rm airflow-cli airflow dags list
docker compose run --rm airflow-cli airflow dags test ingestion_quotidienne 2026-12-10
docker compose run --rm airflow-cli airflow backfill create --dag-id ingestion_quotidienne --from-date 2026-12-05 --to-date 2026-12-11
docker compose run --rm airflow-cli airflow variables set simulate_failure true
```
