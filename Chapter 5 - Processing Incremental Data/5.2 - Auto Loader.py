# Databricks notebook source
# MAGIC %md
# MAGIC # Auto Loader in Action

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC
# MAGIC <div  style="text-align: center;">
# MAGIC   <img src="https://raw.githubusercontent.com/derar-alhussein/oreilly-databricks-dea/main/Includes/Images/school_schema.png" alt="School Schema">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ## Änderungen für die Free Edition
# MAGIC Aufgaben und Abfragen sind wie im Buch; geändert ist nur der Unterbau.
# MAGIC - Setup: `%run ../Includes/School-Setup-FreeEdition`. Tabellen liegen in `workspace.dea_book`, Schema- und Checkpoint-Pfad im Volume (`checkpoint_path`) statt unter `dbfs:/mnt`.
# MAGIC - Auto Loader läuft mit `trigger(availableNow=True)` in der Funktion `ingest_enrollments()`: Er lädt alle neuen Dateien und stoppt.
# MAGIC   Im Buch läuft der Stream dauerhaft und nimmt neue Dateien sofort auf; hier startet man ihn nach `load_new_data()` erneut.
# MAGIC   Welche Dateien schon geladen sind, merkt sich Auto Loader im Checkpoint; das ist dasselbe Verhalten wie im Buch.
# MAGIC
# MAGIC **Belege** (abgerufen am 08.12.2026):
# MAGIC - Unterstützte Trigger auf Serverless: https://docs.databricks.com/aws/en/compute/serverless/limitations
# MAGIC - Auto Loader: https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/
# MAGIC - Volumes statt DBFS: https://docs.databricks.com/aws/en/volumes/
# COMMAND ----------

# MAGIC %run ../Includes/School-Setup-FreeEdition

# COMMAND ----------

files = dbutils.fs.ls(f"{dataset_school}/enrollments-json-raw")
display(files)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Setting up Auto Loader

# COMMAND ----------

def ingest_enrollments():
    (spark.readStream
               .format("cloudFiles")
               .option("cloudFiles.format", "json")
               .option("cloudFiles.inferColumnTypes","true")
               .option("cloudFiles.schemaLocation", f"{checkpoint_path}/enrollments")
               .load(f"{dataset_school}/enrollments-json-raw")
         .writeStream
               .trigger(availableNow=True)
               .option("checkpointLocation", f"{checkpoint_path}/enrollments")
               .table("enrollments_updates")
               .awaitTermination()
    )

ingest_enrollments()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM enrollments_updates

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(1) FROM enrollments_updates

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Observing Auto Loader

# COMMAND ----------

load_new_data()

# COMMAND ----------

files = dbutils.fs.ls(f"{dataset_school}/enrollments-json-raw")
display(files)

# COMMAND ----------

# Free Edition: Auto Loader erneut starten; er lädt nur die neue Datei, die bereits geladenen merkt er sich im Checkpoint
ingest_enrollments()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) FROM enrollments_updates

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Exploring table history

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY enrollments_updates

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Cleaning up

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE enrollments_updates

# COMMAND ----------

dbutils.fs.rm(f"{checkpoint_path}/enrollments", True)
