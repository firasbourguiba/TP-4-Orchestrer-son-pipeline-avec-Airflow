-- Séance 3 · connecté en INTEGRATION (oracle-free-integration), F5.
-- Une observation météo par lieu et par instant, typée, dédupliquée. Alimentée depuis staging.meteo_raw.
CREATE TABLE meteo (
    id              NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    latitude        NUMBER(8,4)    NOT NULL,
    longitude       NUMBER(8,4)    NOT NULL,
    observed_at     TIMESTAMP WITH TIME ZONE NOT NULL,   -- l'instant de la mesure, en UTC
    temperature_c   NUMBER(5,1)    NOT NULL,
    wind_kmh        NUMBER(5,1)    NOT NULL,
    staging_id      NUMBER         NOT NULL,             -- la ligne de staging d'où vient cette version
    ingested_at     TIMESTAMP WITH TIME ZONE NOT NULL,   -- quand staging l'a reçue
    transformed_at  TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
);
-- La clé métier. Oracle 23ai refuse TIMESTAMP WITH TIME ZONE dans une contrainte UNIQUE (ORA-02329) :
-- on indexe donc l'instant converti en UTC (type TIMESTAMP), ce qui est la même clé.
CREATE UNIQUE INDEX uq_meteo_obs ON meteo (latitude, longitude, SYS_EXTRACT_UTC(observed_at));
