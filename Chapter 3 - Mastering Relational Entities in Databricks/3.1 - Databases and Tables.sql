-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Putting Relational Entities into Practice

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Statt `hive_metastore` nutzt dieses Notebook den Unity-Catalog-Katalog `workspace`.
-- MAGIC In Unity Catalog braucht jede External Table und jede Schema-`MANAGED LOCATION` eine **External Location** (Storage Credential plus Cloud-Pfad).
-- MAGIC Die Free Edition hat keinen eigenen Cloud-Speicher, daher lassen sich diese Teile nicht ausführen. Sie zeigen den erwarteten Fehler;
-- MAGIC der Originalcode des Buchs steht als Codeblock daneben. `dbfs:/mnt` und `dbfs:/user/hive/warehouse` sind gesperrt (`DBFS_DISABLED`).
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - Free Edition nur Serverless mit Unity Catalog: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
-- MAGIC - Serverless: DBFS eingeschränkt, keine Global Temp Views: https://docs.databricks.com/aws/en/compute/serverless/limitations
-- MAGIC - External Tables brauchen eine External Location: https://docs.databricks.com/aws/en/tables/external
-- MAGIC - `UNDROP`, 7 Tage Wiederherstellung: https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-undrop-table
-- MAGIC - Hive Metastore ist Legacy: https://docs.databricks.com/aws/en/data-governance/unity-catalog/hive-metastore

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Working in the Default Schema

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Creating managed tables

-- COMMAND ----------

USE CATALOG workspace;

CREATE TABLE managed_default
 (country STRING, code STRING, dial_code STRING);

INSERT INTO managed_default
VALUES ('France', 'Fr', '+33')

-- COMMAND ----------

DESCRIBE EXTENDED managed_default

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Creating external tables

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Buch (Hive Metastore): LOCATION 'dbfs:/mnt/demo/external_default'
-- MAGIC # Unity Catalog: LOCATION muss ein Cloud-Pfad unter einer External Location sein, z. B. s3://<bucket>/demo/external_default.
-- MAGIC # Erwarteter Fehler in der Free Edition: Es gibt keine External Location für den Pfad.
-- MAGIC try:
-- MAGIC     spark.sql("""
-- MAGIC         CREATE TABLE external_default
-- MAGIC          (country STRING, code STRING, dial_code STRING)
-- MAGIC         LOCATION 's3://example-bucket/demo/external_default'
-- MAGIC     """)
-- MAGIC except Exception as e:
-- MAGIC     print("Erwarteter Fehler:", str(e).splitlines()[0])

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Buch (nicht ausführbar ohne External Location):
-- MAGIC ```sql
-- MAGIC INSERT INTO external_default
-- MAGIC VALUES ('France', 'Fr', '+33');
-- MAGIC
-- MAGIC DESCRIBE EXTENDED external_default
-- MAGIC ```

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Dropping tables

-- COMMAND ----------

DROP TABLE managed_default

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Erwarteter Fehler (auch im Buch): Die Tabelle existiert nicht mehr
-- MAGIC try:
-- MAGIC     spark.sql("SELECT * FROM managed_default").collect()
-- MAGIC except Exception as e:
-- MAGIC     print("Erwarteter Fehler:", str(e).splitlines()[0])

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Free Edition:** Statt `%fs ls 'dbfs:/user/hive/warehouse/managed_default'`: Eine gelöschte UC-Managed-Table bleibt
-- MAGIC standardmäßig 7 Tage wiederherstellbar (`UNDROP TABLE`), danach entfernt Databricks die Dateien.
-- MAGIC
-- MAGIC Bei einer External Table löscht `DROP TABLE` nur die Metadaten; die Dateien unter `LOCATION` bleiben liegen. Das zeigt das Buch so:
-- MAGIC ```sql
-- MAGIC DROP TABLE external_default;
-- MAGIC SELECT * FROM external_default;                 -- Fehler: Tabelle existiert nicht mehr
-- MAGIC %fs ls 'dbfs:/mnt/demo/external_default'         -- Dateien sind noch da
-- MAGIC SELECT * FROM DELTA.`dbfs:/mnt/demo/external_default`  -- und weiterhin lesbar
-- MAGIC ```

-- COMMAND ----------

SHOW TABLES DROPPED

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Working in a New Schema

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Creating a new database

-- COMMAND ----------

CREATE SCHEMA new_default

-- COMMAND ----------

DESCRIBE DATABASE EXTENDED new_default

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Creating tables in the new database

-- COMMAND ----------

USE DATABASE new_default;

-- create a managed table
CREATE TABLE managed_new_default
 (country STRING, code STRING, dial_code STRING);

INSERT INTO managed_new_default
VALUES ('France', 'Fr', '+33');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Buch, External Table im neuen Schema (nicht ausführbar ohne External Location):
-- MAGIC ```sql
-- MAGIC CREATE TABLE external_new_default
-- MAGIC  (country STRING, code STRING, dial_code STRING)
-- MAGIC LOCATION 'dbfs:/mnt/demo/external_new_default';
-- MAGIC
-- MAGIC INSERT INTO external_new_default
-- MAGIC VALUES ('France', 'Fr', '+33');
-- MAGIC ```

-- COMMAND ----------

DESCRIBE EXTENDED managed_new_default

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Dropping tables

-- COMMAND ----------

DROP TABLE managed_new_default
-- Buch zusätzlich: DROP TABLE external_new_default;

-- COMMAND ----------

-- Buch: %fs ls 'dbfs:/user/hive/warehouse/new_default.db/managed_new_default'
SHOW TABLES DROPPED IN new_default

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Working In a Custom-Location Schema

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Creating the database

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Buch (Hive Metastore): CREATE SCHEMA custom LOCATION 'dbfs:/Shared/schemas/custom.db'
-- MAGIC # Unity Catalog: CREATE SCHEMA ... MANAGED LOCATION '<cloud-pfad>' braucht ebenfalls eine External Location.
-- MAGIC # Erwarteter Fehler in der Free Edition:
-- MAGIC try:
-- MAGIC     spark.sql("CREATE SCHEMA custom MANAGED LOCATION 's3://example-bucket/schemas/custom'")
-- MAGIC except Exception as e:
-- MAGIC     print("Erwarteter Fehler:", str(e).splitlines()[0])

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Der Rest dieses Abschnitts setzt das Schema `custom` mit eigenem Speicherort voraus. Buchcode (nicht ausführbar ohne External Location):
-- MAGIC ```sql
-- MAGIC DESCRIBE DATABASE EXTENDED custom;
-- MAGIC
-- MAGIC USE DATABASE custom;
-- MAGIC
-- MAGIC -- Create a managed table
-- MAGIC CREATE TABLE managed_custom
-- MAGIC  (country STRING, code STRING, dial_code STRING);
-- MAGIC
-- MAGIC INSERT INTO managed_custom
-- MAGIC VALUES ('France', 'Fr', '+33');
-- MAGIC
-- MAGIC -- Create an external table
-- MAGIC CREATE TABLE external_custom
-- MAGIC  (country STRING, code STRING, dial_code STRING)
-- MAGIC LOCATION 'dbfs:/mnt/demo/external_custom';
-- MAGIC
-- MAGIC INSERT INTO external_custom
-- MAGIC VALUES ('France', 'Fr', '+33');
-- MAGIC
-- MAGIC DESCRIBE EXTENDED managed_custom;
-- MAGIC DESCRIBE EXTENDED external_custom;
-- MAGIC
-- MAGIC DROP TABLE managed_custom;
-- MAGIC DROP TABLE external_custom;
-- MAGIC
-- MAGIC %fs ls 'dbfs:/Shared/schemas/custom.db/managed_custom'   -- Managed-Daten: gelöscht
-- MAGIC %fs ls 'dbfs:/mnt/demo/external_custom'                  -- External-Daten: bleiben
-- MAGIC ```
