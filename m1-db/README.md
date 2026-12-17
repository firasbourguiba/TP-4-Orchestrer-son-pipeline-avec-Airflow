# m1-db – migrations de la base du module

Appliquer dans l'ordre, chacune depuis la bonne connexion SQL Developer, avec F5.

| Fichier | Connexion | Séance |
| --- | --- | --- |
| 000_create_schemas.sql | oracle-free-admin (system) | 1 |
| 001_staging_meteo_raw.sql | oracle-free-staging | 1 |
| 002_staging_checkpoints.sql | oracle-free-staging | 2 |
| 003_staging_github_issues_raw.sql | oracle-free-staging | 2 |
| 004_staging_commandes_raw.sql | oracle-free-staging | 2 |
| 005_staging_meteo_external_id.sql | oracle-free-staging | 3 |
| 006_staging_meteo_rejects.sql | oracle-free-staging | 3 |
| 007_grant_staging_to_integration.sql | oracle-free-staging | 3 |
| 008_integration_meteo.sql | oracle-free-integration | 3 |
| 009_grant_integration_to_mart.sql | oracle-free-integration | 3 |
| 010_mart_temperature_jour.sql | oracle-free-mart | 3 |

On ne modifie jamais une migration déjà appliquée : on en ajoute une nouvelle.
Un GRANT est donné par le propriétaire de la table, depuis sa propre connexion.
