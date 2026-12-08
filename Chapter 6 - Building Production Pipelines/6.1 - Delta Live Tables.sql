-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Implementing DLT Pipelines

-- COMMAND ----------

-- MAGIC %md-sandbox
-- MAGIC
-- MAGIC <div  style="text-align: center;">
-- MAGIC   <img src="https://raw.githubusercontent.com/derar-alhussein/oreilly-databricks-dea/main/Includes/Images/school_schema.png" alt="School Schema">
-- MAGIC </div>

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Aufgaben und Abfragen sind wie im Buch; geändert ist nur der Unterbau. DLT heißt heute Lakeflow Declarative Pipelines (Lakeflow Spark Declarative Pipelines).
-- MAGIC - Pipeline mit Unity Catalog anlegen: Katalog `workspace`, Zielschema `school_dlt_db`, Serverless (in der Free Edition die einzige Option). Quellcode: dieses Notebook, ab Abschnitt 6.4 zusätzlich `6.4 - CDC Pipeline`.
-- MAGIC - Vorher einmal `6.3 - Land New Data` (bis einschließlich `%run ../Includes/School-Setup-FreeEdition`) ausführen, damit der Datensatz im Volume liegt.
-- MAGIC - Datenpfad direkt im Code (`/Volumes/workspace/dea_book/school/dataset/...`). Das Buch setzt ihn mit `SET school.dataset_path=dbfs:/mnt/...` und schreibt `${school.dataset_path}`; hier steht der Volume-Pfad wie in den übrigen Kapiteln direkt im Code.
-- MAGIC - `cloud_files(...)` → `STREAM read_files(...)` (Auto Loader in SQL).
-- MAGIC - Präfix `LIVE.` entfällt; `STREAM(LIVE.x)` → `STREAM(x)`.
-- MAGIC - `CREATE OR REFRESH LIVE TABLE` / `STREAMING LIVE TABLE` → `CREATE OR REFRESH MATERIALIZED VIEW` / `STREAMING TABLE`.
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - `CREATE OR REFRESH STREAMING TABLE ... FROM STREAM read_files(...)`: https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-create-streaming-table
-- MAGIC - `CREATE OR REFRESH MATERIALIZED VIEW`: https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-create-materialized-view
-- MAGIC - `LIVE`-Schema veraltet, im Default-Publishing-Mode ignoriert: https://docs.databricks.com/aws/en/ldp/live-schema
-- MAGIC - `read_files`: https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files
-- MAGIC - Free Edition: nur Serverless, eine aktive Pipeline je Typ: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Bronze layer

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Creating a streaming table

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE enrollments_raw
COMMENT "The raw courses enrollments, ingested from enrollments-dlt-raw folder"
AS SELECT * FROM STREAM read_files("/Volumes/workspace/dea_book/school/dataset/enrollments-dlt-raw",
                                   format => "json",
                                   inferColumnTypes => true)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Creating a materialized view

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW students
COMMENT "The students lookup table, ingested from students-json"
AS SELECT * FROM json.`/Volumes/workspace/dea_book/school/dataset/students-json`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Silver layer

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE enrollments_cleaned (
 CONSTRAINT valid_order_number EXPECT (enroll_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT "The cleaned courses enrollments with valid enroll_id"
AS
 SELECT enroll_id, quantity, o.student_id, c.profile:first_name as f_name, c.profile:last_name as l_name,
        cast(from_unixtime(enroll_timestamp, 'yyyy-MM-dd HH:mm:ss') AS timestamp) formatted_timestamp,
        o.courses, c.profile:address:country as country
 FROM STREAM(enrollments_raw) o
 LEFT JOIN students c
   ON o.student_id = c.student_id

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Gold layer

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW uk_daily_student_courses
COMMENT "Daily number of courses per student in United Kingdom"
AS
 SELECT student_id, f_name, l_name, date_trunc("DD", formatted_timestamp) order_date, sum(quantity) courses_counts
 FROM enrollments_cleaned
 WHERE country = "United Kingdom"
 GROUP BY student_id, f_name, l_name, date_trunc("DD", formatted_timestamp)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Configuring DLT Pipelines

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Modifying DLT pipelines

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW fr_daily_student_courses
COMMENT "Daily number of courses per student in France"
AS
 SELECT student_id, f_name, l_name, date_trunc("DD", formatted_timestamp) order_date, sum(quantity) courses_counts
 FROM enrollments_cleaned
 WHERE country = "France"
 GROUP BY student_id, f_name, l_name, date_trunc("DD", formatted_timestamp)
