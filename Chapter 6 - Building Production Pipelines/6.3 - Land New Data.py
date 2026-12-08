# Databricks notebook source
# MAGIC %md
# MAGIC # Processing Change Data Capture

# COMMAND ----------

# MAGIC %md
# MAGIC ## Änderungen für die Free Edition
# MAGIC Aufgaben und Abfragen sind wie im Buch; geändert ist nur der Unterbau. DLT heißt heute Lakeflow Declarative Pipelines (Lakeflow Spark Declarative Pipelines).
# MAGIC - Setup: `%run ../Includes/School-Setup-FreeEdition` statt `School-Setup`; neue Dateien landen im Volume `/Volumes/workspace/dea_book/school/dataset`.
# MAGIC - `${dataset.school}` in SQL → Volume-Pfad direkt im Code.
# MAGIC
# MAGIC **Belege** (abgerufen am 08.12.2026):
# MAGIC - Serverless: `${var}`-Referenzen nicht unterstützt: https://docs.databricks.com/aws/en/compute/serverless/limitations
# MAGIC - Volumes: https://docs.databricks.com/aws/en/volumes/

# COMMAND ----------

# MAGIC %run ../Includes/School-Setup-FreeEdition

# COMMAND ----------

load_new_json_data()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * from json.`/Volumes/workspace/dea_book/school/dataset/courses-cdc/02.json`
