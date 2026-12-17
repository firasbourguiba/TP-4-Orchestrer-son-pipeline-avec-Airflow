-- Séance 3 · connecté en MART (oracle-free-mart), F5.
-- La question métier : « quelle température a-t-il fait chaque jour, à chaque endroit suivi ? »
CREATE TABLE temperature_jour (
    jour            DATE           NOT NULL,
    latitude        NUMBER(8,4)    NOT NULL,
    longitude       NUMBER(8,4)    NOT NULL,
    temp_min_c      NUMBER(5,1)    NOT NULL,
    temp_max_c      NUMBER(5,1)    NOT NULL,
    temp_moy_c      NUMBER(5,1)    NOT NULL,
    vent_max_kmh    NUMBER(5,1)    NOT NULL,
    nb_observations NUMBER         NOT NULL,
    computed_at     TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    CONSTRAINT pk_temperature_jour PRIMARY KEY (jour, latitude, longitude)
);

-- La vue est ce que les analystes et les dashboards utilisent : des noms parlants, pas de colonnes techniques.
CREATE OR REPLACE VIEW v_temperature_jour AS
SELECT TO_CHAR(jour, 'YYYY-MM-DD')          AS jour,
       latitude, longitude,
       temp_min_c  AS "temperature_min",
       temp_max_c  AS "temperature_max",
       temp_moy_c  AS "temperature_moyenne",
       vent_max_kmh AS "vent_max",
       nb_observations AS "observations"
FROM temperature_jour;
