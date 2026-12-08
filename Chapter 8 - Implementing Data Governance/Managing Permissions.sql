-- Änderungen für die Free Edition
-- Aufgaben wie im Buch; geändert ist nur der Unterbau. Die Free Edition hat nur Unity Catalog, keinen Hive Metastore.
--  * Katalog workspace statt hive_metastore. Kein LOCATION am Schema: Ein eigener Speicherort braucht in Unity Catalog
--    eine External Location; ohne Angabe nutzt das Schema den verwalteten Speicher.
--  * Privilegien heißen in Unity Catalog anders: USAGE -> USE SCHEMA, CREATE -> CREATE TABLE.
--    READ_METADATA (Hive) entfällt hier; Unity Catalog kennt dafür READ METADATA bzw. BROWSE.
--  * Grantees müssen in Unity Catalog existieren. hr_team und eve@example.com gibt es im Workspace nicht
--    (Fehler PRINCIPAL_DOES_NOT_EXIST), daher hier die eingebaute Gruppe `account users`.
--
-- Belege (abgerufen am 08.12.2026):
--  * Hive-Metastore-Table-ACLs sind ein Legacy-Modell:
--    https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/table-acls/
--  * Unity-Catalog-Privilegien (USE SCHEMA, CREATE TABLE, READ METADATA, BROWSE):
--    https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/privileges
--  * External Tables und Speicherorte brauchen eine External Location: https://docs.databricks.com/aws/en/tables/external

-- ============================================================================================================
-- VERALTET FÜR DIE PRÜFUNG 2026 – Buchfassung mit Hive-Metastore-Table-ACLs (läuft in der Free Edition nicht,
-- Katalog hive_metastore fehlt). Nur zum Vergleich, auskommentiert:
-- ============================================================================================================
-- -- Creating data objects
-- CREATE DATABASE IF NOT EXISTS hive_metastore.hr_db
-- LOCATION 'dbfs:/mnt/demo/hr_db.db';
--
-- CREATE TABLE hive_metastore.hr_db.employees
-- (id INT, name STRING, salary DOUBLE, city STRING);
--
-- INSERT INTO hive_metastore.hr_db.employees
-- VALUES (1, "Felipe", 3000, "London"),
--       (2, "Sachin", 3400, "New York"),
--       (3, "Anna", 3600, "London"),
--       (4, "Hong-Thai", 3200, "London"),
--       (5, "Charlotte", 3500, "New York"),
--       (6, "Amine", 3400, "New York"),
--       (7, "Emily", 3200, "London");
--
-- CREATE VIEW hive_metastore.hr_db.london_employees_vw
-- AS SELECT * FROM hive_metastore.hr_db.employees WHERE city = 'London';
--
-- -- Configuring object permissions
-- ---- Granting privileges to a group:
-- GRANT SELECT, MODIFY, READ_METADATA, CREATE
-- ON SCHEMA hive_metastore.hr_db TO hr_team;
--
-- GRANT USAGE ON SCHEMA hive_metastore.hr_db TO hr_team;
--
-- ---- Granting privileges to an individual user
-- GRANT SELECT
-- ON VIEW hive_metastore.hr_db.london_employees_vw TO `eve@example.com`;
--
-- ---- Reviewing assigned permissions
-- SHOW GRANTS ON SCHEMA hive_metastore.hr_db;
--
-- SHOW GRANTS ON VIEW hive_metastore.hr_db.london_employees_vw;
-- ============================================================================================================

-- Unity-Catalog-Fassung (Free Edition):
-- Creating data objects
CREATE SCHEMA IF NOT EXISTS workspace.hr_db;

CREATE TABLE workspace.hr_db.employees
(id INT, name STRING, salary DOUBLE, city STRING);

INSERT INTO workspace.hr_db.employees
VALUES (1, "Felipe", 3000, "London"),
      (2, "Sachin", 3400, "New York"),
      (3, "Anna", 3600, "London"),
      (4, "Hong-Thai", 3200, "London"),
      (5, "Charlotte", 3500, "New York"),
      (6, "Amine", 3400, "New York"),
      (7, "Emily", 3200, "London");

CREATE VIEW workspace.hr_db.london_employees_vw
AS SELECT * FROM workspace.hr_db.employees WHERE city = 'London';

-- Configuring object permissions
---- Granting privileges to a group (Buch: hr_team, Privilegien SELECT, MODIFY, READ_METADATA, CREATE):
GRANT SELECT, MODIFY, CREATE TABLE
ON SCHEMA workspace.hr_db TO `account users`;

---- Buch: GRANT USAGE ON SCHEMA ...
GRANT USE SCHEMA ON SCHEMA workspace.hr_db TO `account users`;

---- Granting privileges to an individual user (Buch: `eve@example.com`)
GRANT SELECT
ON VIEW workspace.hr_db.london_employees_vw TO `account users`;

---- Reviewing assigned permissions
SHOW GRANTS ON SCHEMA workspace.hr_db;

SHOW GRANTS ON VIEW workspace.hr_db.london_employees_vw;
