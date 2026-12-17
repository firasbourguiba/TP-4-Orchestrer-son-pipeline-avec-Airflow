# m1-ingestion – séance 4

Identique à la séance 3, plus `ingest/meteo_hourly.py` : les observations horaires d'un lieu pour une date donnée
(`start_date`/`end_date` d'Open-Meteo). C'est ce que le DAG appelle avec `data_interval_start`, et c'est ce qui rend
le backfill possible : demander « le 10 décembre » redonne toujours le 10 décembre.

Tests : `python -m pytest -q` (9 tests, sans réseau ni base).
