-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Writing to Tables

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Aufgaben und Abfragen sind wie im Buch; geändert ist nur der Unterbau.
-- MAGIC - Setup: `%run ../Includes/School-Setup-FreeEdition` statt `School-Setup`. Tabellen liegen in `workspace.dea_book` statt im `hive_metastore`.
-- MAGIC - Datenpfad: Das Buch setzt ihn als Spark-Konfiguration und schreibt `${dataset.school}` in SQL. Auf Serverless geht das nicht; der Volume-Pfad `/Volumes/workspace/dea_book/school/dataset` steht direkt im Code (in Python weiter als Variable `dataset_school`).
-- MAGIC - Kommentar zu `input_file_name()`: in Unity Catalog `_metadata.file_path` verwenden.
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - Serverless: `${var}`-Referenzen und `REFRESH TABLE` nicht unterstützt, DBFS eingeschränkt: https://docs.databricks.com/aws/en/compute/serverless/limitations
-- MAGIC - `input_file_name()` nicht in Unity Catalog: https://docs.databricks.com/aws/en/sql/language-manual/functions/input_file_name
-- MAGIC - Spalte `_metadata`: https://docs.databricks.com/aws/en/ingestion/file-metadata-column

-- COMMAND ----------

-- MAGIC %md-sandbox
-- MAGIC
-- MAGIC <div  style="text-align: center;">
-- MAGIC   <img src="https://raw.githubusercontent.com/derar-alhussein/oreilly-databricks-dea/main/Includes/Images/school_schema.png" alt="School Schema">
-- MAGIC </div>

-- COMMAND ----------

-- MAGIC %run ../Includes/School-Setup-FreeEdition

-- COMMAND ----------

CREATE TABLE enrollments AS
SELECT * FROM parquet.`/Volumes/workspace/dea_book/school/dataset/enrollments`

-- COMMAND ----------

SELECT * FROM enrollments

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Replacing Data

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 1. CREATE OR REPLACE TABLE statement

-- COMMAND ----------

CREATE OR REPLACE TABLE enrollments AS
SELECT * FROM parquet.`/Volumes/workspace/dea_book/school/dataset/enrollments`

-- COMMAND ----------

DESCRIBE HISTORY enrollments

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 2. INSERT OVERWRITE

-- COMMAND ----------

INSERT OVERWRITE enrollments
SELECT * FROM parquet.`/Volumes/workspace/dea_book/school/dataset/enrollments`

-- COMMAND ----------

DESCRIBE HISTORY enrollments

-- COMMAND ----------

-- INSERT OVERWRITE enrollments
-- SELECT *, input_file_name() FROM parquet.`/Volumes/workspace/dea_book/school/dataset/enrollments`
-- Free Edition: input_file_name() gibt es in Unity Catalog nicht; dort _metadata.file_path verwenden.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Appending Data

-- COMMAND ----------

INSERT INTO enrollments
SELECT * FROM parquet.`/Volumes/workspace/dea_book/school/dataset/enrollments-new`

-- COMMAND ----------

SELECT count(1) FROM enrollments

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Merging Data

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW students_updates AS
SELECT * FROM json.`/Volumes/workspace/dea_book/school/dataset/students-json-new`;

-- COMMAND ----------

MERGE INTO students c
USING students_updates u
ON c. student_id = u. student_id
WHEN MATCHED AND c.email IS NULL AND u.email IS NOT NULL THEN
 UPDATE SET email = u.email, updated = u.updated
WHEN NOT MATCHED THEN INSERT *

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW courses_updates
  (course_id STRING, title STRING, instructor STRING,
   category STRING, price DOUBLE)
USING CSV
OPTIONS (
 path = "/Volumes/workspace/dea_book/school/dataset/courses-csv-new",
 header = "true",
 delimiter = ";"
);

-- COMMAND ----------

MERGE INTO courses c
USING courses_updates u
ON c.course_id = u.course_id AND c.title = u.title
WHEN NOT MATCHED AND u.category = 'Computer Science' THEN
 INSERT *

-- COMMAND ----------


