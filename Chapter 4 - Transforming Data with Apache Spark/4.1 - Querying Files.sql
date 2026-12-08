-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Querying Data Files

-- COMMAND ----------

-- MAGIC %md-sandbox
-- MAGIC
-- MAGIC <div  style="text-align: center;">
-- MAGIC   <img src="https://raw.githubusercontent.com/derar-alhussein/oreilly-databricks-dea/main/Includes/Images/school_schema.png" alt="School Schema">
-- MAGIC </div>

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Querying JSON Format

-- COMMAND ----------

-- MAGIC %run ../Includes/School-Setup-FreeEdition

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Aufgaben und Abfragen sind wie im Buch; geändert ist nur der Unterbau.
-- MAGIC - Setup: `%run ../Includes/School-Setup-FreeEdition` statt `School-Setup`. Tabellen liegen in `workspace.dea_book` statt im `hive_metastore`.
-- MAGIC - Datenpfad: Das Buch setzt ihn als Spark-Konfiguration und schreibt `${dataset.school}` in SQL. Auf Serverless geht das nicht; der Volume-Pfad `/Volumes/workspace/dea_book/school/dataset` steht direkt im Code (in Python weiter als Variable `dataset_school`).
-- MAGIC - `input_file_name()` → `_metadata.file_path`.
-- MAGIC - `CREATE TABLE courses_csv ... USING CSV LOCATION ...` (Nicht-Delta-Tabelle über Dateien) ist in Unity Catalog eine External Table und braucht eine External Location; Volume-Pfade sind dafür nicht erlaubt. Die Zelle zeigt den erwarteten Fehler, danach ersetzt eine Temp View mit denselben Optionen die Tabelle.
-- MAGIC - `REFRESH TABLE` ist auf Serverless nicht unterstützt (erwarteter Fehler).
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - Serverless: `${var}`-Referenzen und `REFRESH TABLE` nicht unterstützt, DBFS eingeschränkt: https://docs.databricks.com/aws/en/compute/serverless/limitations
-- MAGIC - `input_file_name()` nicht in Unity Catalog: https://docs.databricks.com/aws/en/sql/language-manual/functions/input_file_name
-- MAGIC - Spalte `_metadata`: https://docs.databricks.com/aws/en/ingestion/file-metadata-column
-- MAGIC - Volumes, keine Tabellen auf Volume-Dateien: https://docs.databricks.com/aws/en/volumes/
-- MAGIC - External Tables brauchen eine External Location: https://docs.databricks.com/aws/en/tables/external

-- COMMAND ----------

-- MAGIC %python
-- MAGIC files = dbutils.fs.ls(f"{dataset_school}/students-json")
-- MAGIC display(files)

-- COMMAND ----------

SELECT * FROM json.`/Volumes/workspace/dea_book/school/dataset/students-json/export_001.json`

-- COMMAND ----------

SELECT * FROM json.`/Volumes/workspace/dea_book/school/dataset/students-json/export_*.json`

-- COMMAND ----------

SELECT * FROM json.`/Volumes/workspace/dea_book/school/dataset/students-json`

-- COMMAND ----------

SELECT COUNT(1) FROM json.`/Volumes/workspace/dea_book/school/dataset/students-json`

-- COMMAND ----------

-- Free Edition: input_file_name() ist in Unity Catalog nicht unterstützt (UC_COMMAND_NOT_SUPPORTED),
-- Ersatz ist die versteckte Spalte _metadata.file_path
SELECT *, _metadata.file_path source_file
FROM json.`/Volumes/workspace/dea_book/school/dataset/students-json`;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Querying Using the text Format

-- COMMAND ----------

SELECT * FROM text.`/Volumes/workspace/dea_book/school/dataset/students-json`

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC ## Querying Using binaryFile Format

-- COMMAND ----------

SELECT * FROM binaryFile.`/Volumes/workspace/dea_book/school/dataset/students-json`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Querying Non-Self-Describing Formats

-- COMMAND ----------

SELECT * FROM csv.`/Volumes/workspace/dea_book/school/dataset/courses-csv`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Registering Tables from Files with CTAS

-- COMMAND ----------

CREATE TABLE students AS
SELECT * FROM json.`/Volumes/workspace/dea_book/school/dataset/students-json`;

DESCRIBE EXTENDED students;

-- COMMAND ----------

CREATE TABLE courses_unparsed AS
SELECT * FROM csv.`/Volumes/workspace/dea_book/school/dataset/courses-csv`;

SELECT * FROM courses_unparsed;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Registering Tables on Foreign Data Sources

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Buch (Hive Metastore): CREATE TABLE courses_csv (...) USING CSV OPTIONS (...) LOCATION "${dataset.school}/courses-csv"
-- MAGIC # Unity Catalog: Eine Nicht-Delta-Tabelle über Dateien ist eine External Table und braucht eine External Location.
-- MAGIC # Volume-Pfade sind als LOCATION nicht erlaubt. Erwarteter Fehler in der Free Edition:
-- MAGIC try:
-- MAGIC     spark.sql("""
-- MAGIC         CREATE TABLE courses_csv
-- MAGIC          (course_id STRING, title STRING, instructor STRING, category STRING, price DOUBLE)
-- MAGIC         USING CSV
-- MAGIC         OPTIONS (
-- MAGIC          header = "true",
-- MAGIC          delimiter = ";")
-- MAGIC         LOCATION "s3://example-bucket/datasets/school/courses-csv"
-- MAGIC     """)
-- MAGIC except Exception as e:
-- MAGIC     print("Erwarteter Fehler:", str(e).splitlines()[0])

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Free Edition:** Damit die folgenden Zellen laufen, ersetzt eine Temp View mit denselben Optionen die Tabelle `courses_csv`.
-- MAGIC Sie liest dieselben CSV-Dateien aus dem Volume, ist aber nur in dieser Session sichtbar.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW courses_csv
 (course_id STRING, title STRING, instructor STRING, category STRING, price DOUBLE)
USING CSV
OPTIONS (
 path = "/Volumes/workspace/dea_book/school/dataset/courses-csv",
 header = "true",
 delimiter = ";")

-- COMMAND ----------

SELECT * FROM courses_csv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ### Limitation

-- COMMAND ----------

DESCRIBE EXTENDED courses_csv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Impact of not having a Delta table

-- COMMAND ----------

-- MAGIC %python
-- MAGIC files = dbutils.fs.ls(f"{dataset_school}/courses-csv")
-- MAGIC display(files)

-- COMMAND ----------

SELECT COUNT(1) FROM courses_csv

-- COMMAND ----------

-- MAGIC %python
-- MAGIC dbutils.fs.cp(f"{dataset_school}/courses-csv/export_001.csv",
-- MAGIC               f"{dataset_school}/courses-csv/copy_001.csv")

-- COMMAND ----------

-- MAGIC %python
-- MAGIC files = dbutils.fs.ls(f"{dataset_school}/courses-csv")
-- MAGIC display(files)

-- COMMAND ----------

SELECT COUNT(1) FROM courses_csv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Free Edition:** Im Buch zeigt die External Table nach dem Kopieren noch die alte Zeilenzahl, weil Spark die Dateiliste im Cache hält;
-- MAGIC erst `REFRESH TABLE` liest die neue Datei. Die Temp View hier liest die Dateien bei jeder Abfrage neu, die Zahl steigt also sofort.
-- MAGIC `REFRESH TABLE` selbst ist auf Serverless nicht unterstützt.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Erwarteter Fehler in der Free Edition: REFRESH TABLE gibt es auf Serverless nicht
-- MAGIC try:
-- MAGIC     spark.sql("REFRESH TABLE courses_csv")
-- MAGIC except Exception as e:
-- MAGIC     print("Erwarteter Fehler:", str(e).splitlines()[0])

-- COMMAND ----------

SELECT COUNT(1) FROM courses_csv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Hybrid approach

-- COMMAND ----------

CREATE TEMP VIEW courses_tmp_vw
  (course_id STRING, title STRING, instructor STRING, category STRING, price DOUBLE)
USING CSV
OPTIONS (
 path = "/Volumes/workspace/dea_book/school/dataset/courses-csv/export_*.csv",
 header = "true",
 delimiter = ";"
);

CREATE TABLE courses AS
 SELECT * FROM courses_tmp_vw;

-- COMMAND ----------

DESCRIBE EXTENDED courses

-- COMMAND ----------

SELECT * FROM courses
