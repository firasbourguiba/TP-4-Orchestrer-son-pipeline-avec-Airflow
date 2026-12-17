-- Séance 2 · connecté en STAGING, F5.
-- Copie brute des lignes de la table PostgreSQL shop.commandes, une ligne par version d'une commande.
CREATE TABLE commandes_raw (
    id            NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source        VARCHAR2(100)  NOT NULL,          -- 'pg_shop'
    endpoint      VARCHAR2(500)  NOT NULL,          -- 'shop.public.commandes'
    external_id   VARCHAR2(200)  NOT NULL,          -- l'id de la commande dans PostgreSQL
    ingested_at   TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    run_id        VARCHAR2(100)  NOT NULL,
    payload       JSON           NOT NULL,          -- la ligne complète, en JSON
    payload_hash  VARCHAR2(64)   NOT NULL,
    CONSTRAINT uq_commandes_raw UNIQUE (source, external_id, payload_hash)
);
