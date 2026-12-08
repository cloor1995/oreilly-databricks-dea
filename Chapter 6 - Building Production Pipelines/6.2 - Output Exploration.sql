-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Examining DLT pipelines

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Aufgaben und Abfragen sind wie im Buch; geändert ist nur der Unterbau. DLT heißt heute Lakeflow Declarative Pipelines (Lakeflow Spark Declarative Pipelines).
-- MAGIC - Eine Unity-Catalog-Pipeline hat keinen Speicherpfad wie `dbfs:/mnt/DEA-Book/dlt` mit `system/events` und `schemas/.../tables`.
-- MAGIC - Das Event Log liest man mit der Tabellenfunktion `event_log()` (hier über `TABLE(...)` einer Pipeline-Tabelle). Standardmäßig darf nur der Run-as-User der Pipeline sie abfragen.
-- MAGIC - Die Tabellen liegen im Zielschema `workspace.school_dlt_db`; `SHOW TABLES` ersetzt das Auflisten des Speicherordners.
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - Event Log in Unity Catalog, `event_log()`: https://docs.databricks.com/aws/en/ldp/monitor-event-logs
-- MAGIC - Funktion `event_log`: https://docs.databricks.com/aws/en/sql/language-manual/functions/event_log

-- COMMAND ----------

-- Buch: %fs ls "dbfs:/mnt/DEA-Book/dlt/system/events" und SELECT * FROM delta.`dbfs:/mnt/DEA-Book/dlt/system/events`
SELECT * FROM event_log(TABLE(workspace.school_dlt_db.uk_daily_student_courses))

-- COMMAND ----------

-- Buch: %fs ls dbfs:/mnt/DEA-Book/dlt/schemas/school_dlt_db/tables
SHOW TABLES IN workspace.school_dlt_db

-- COMMAND ----------

SELECT * FROM workspace.school_dlt_db.uk_daily_student_courses
