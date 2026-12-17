-- Séance 1 · à exécuter UNE FOIS connecté en SYSTEM (connexion oracle-free-admin), F5.
CREATE USER staging IDENTIFIED BY staging QUOTA UNLIMITED ON users;
GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW, CREATE SEQUENCE TO staging;

CREATE USER integration IDENTIFIED BY integration QUOTA UNLIMITED ON users;
GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW, CREATE SEQUENCE TO integration;

CREATE USER mart IDENTIFIED BY mart QUOTA UNLIMITED ON users;
GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW, CREATE SEQUENCE TO mart;
-- Aucun schéma ne voit les tables des autres : les droits de lecture entre couches
-- seront donnés table par table, au moment de la transformation (séance 3).
