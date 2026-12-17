-- Séance 2 · à exécuter connecté en STAGING (connexion oracle-free-staging), F5.
-- Une ligne par connecteur : où il s'est arrêté la dernière fois.
CREATE TABLE checkpoints (
    connector    VARCHAR2(100) PRIMARY KEY,                     -- 'github_issues', 'pg_commandes'
    cursor_value VARCHAR2(500) NOT NULL,                        -- une URL de page, un timestamp, un id...
    updated_at   TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
);
