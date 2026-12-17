-- Séance 3 · connecté en STAGING (oracle-free-staging), F5.
-- Dead-letter queue de la source météo : ce que la validation a refusé, avec la raison. Rien n'est perdu.
CREATE TABLE meteo_rejects (
    id            NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source        VARCHAR2(100)  NOT NULL,
    endpoint      VARCHAR2(500)  NOT NULL,
    rejected_at   TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    run_id        VARCHAR2(100)  NOT NULL,
    reason        VARCHAR2(500)  NOT NULL,          -- 'current.temperature_2m: Input should be <= 60'
    payload       JSON           NOT NULL           -- l'objet tel quel, pour pouvoir le rejouer après correction
);
