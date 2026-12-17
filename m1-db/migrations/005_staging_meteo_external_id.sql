-- Séance 3 · connecté en STAGING, F5.
-- meteo_raw date de la séance 1 et n'a pas de colonne external_id. On ne modifie pas 001 : on ajoute une migration.
-- Les lignes déjà présentes gardent external_id à NULL ; les nouvelles le remplissent (lieu@instant).
ALTER TABLE meteo_raw ADD (external_id VARCHAR2(200));
