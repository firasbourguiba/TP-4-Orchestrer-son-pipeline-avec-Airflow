# Ressources – Séance 4 : orchestration avec Apache Airflow

| Dossier | Contenu | Usage |
| --- | --- | --- |
| airflow/ | docker-compose.yml (Airflow 3.3, LocalExecutor), dags/ingestion_quotidienne.py, README | `cd airflow && docker compose up airflow-init && docker compose up -d` |
| m1-ingestion/ | séance 3 + ingest/meteo_hourly.py (une journée donnée, pour le backfill) + son test | monté dans Airflow ; `python -m pytest -q` en local |
| m1-db/ | migrations 000 à 010 (inchangées) | référence |

Prérequis : Oracle Free qui tourne (conteneur oracle-free), migrations 000-010 appliquées.
Voir la fiche « Prérequis et installation – Séance 4 ».
