-- Séance 3 · connecté en STAGING (le propriétaire donne le droit), F5.
-- Lecture seule, table par table : integration lit meteo_raw et rien d'autre.
GRANT SELECT ON meteo_raw TO integration;
