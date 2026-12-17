-- Séance 2 · connecté en STAGING, F5.
CREATE TABLE github_issues_raw (
    id            NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source        VARCHAR2(100)  NOT NULL,          -- 'github'
    endpoint      VARCHAR2(500)  NOT NULL,          -- l'URL de la page, sans le token
    external_id   VARCHAR2(200)  NOT NULL,          -- le numéro de l'issue
    ingested_at   TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    run_id        VARCHAR2(100)  NOT NULL,
    payload       JSON           NOT NULL,          -- l'issue telle que l'API la renvoie
    payload_hash  VARCHAR2(64)   NOT NULL,
    CONSTRAINT uq_github_issues_raw UNIQUE (source, external_id, payload_hash)
);
