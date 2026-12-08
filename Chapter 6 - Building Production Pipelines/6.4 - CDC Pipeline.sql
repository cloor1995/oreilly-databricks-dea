-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Extending DLT Pipelines with New Notebooks

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Aufgaben und Abfragen sind wie im Buch; geändert ist nur der Unterbau. DLT heißt heute Lakeflow Declarative Pipelines (Lakeflow Spark Declarative Pipelines).
-- MAGIC - Datenpfad direkt im Code statt `SET school.dataset_path=...` und `${school.dataset_path}`, `STREAM read_files(...)` statt `cloud_files(...)`, ohne `LIVE.`.
-- MAGIC - `APPLY CHANGES INTO` → `AUTO CDC INTO`, als `CREATE FLOW ... AS AUTO CDC INTO` auf eine vorher leer angelegte Streaming Table. Die APPLY-CHANGES-APIs gibt es noch, empfohlen ist AUTO CDC.
-- MAGIC - `CREATE TEMPORARY LIVE VIEW` → `CREATE TEMPORARY VIEW`.
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - AUTO CDC ersetzt APPLY CHANGES: https://docs.databricks.com/aws/en/ldp/cdc
-- MAGIC - Syntax `AUTO CDC INTO`: https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-apply-changes-into
-- MAGIC - `CREATE TEMPORARY VIEW` (pipelines): https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-create-temporary-view
-- MAGIC - `LIVE`-Schema veraltet, im Default-Publishing-Mode ignoriert: https://docs.databricks.com/aws/en/ldp/live-schema

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE courses_bronze
COMMENT "The raw courses data, ingested from CDC feed"
AS SELECT * FROM STREAM read_files("/Volumes/workspace/dea_book/school/dataset/courses-cdc", format => "json")

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE courses_silver;

-- COMMAND ----------

-- Buch: APPLY CHANGES INTO LIVE.courses_silver FROM STREAM(LIVE.courses_bronze) ...
CREATE FLOW courses_silver_cdc AS AUTO CDC INTO courses_silver
 FROM STREAM(courses_bronze)
 KEYS (course_id)
 APPLY AS DELETE WHEN row_status = "DELETE"
 SEQUENCE BY row_time
 COLUMNS * EXCEPT (row_status, row_time)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW instructor_counts_stats
 COMMENT "Number of courses per instructor"
AS SELECT instructor, count(*) as courses_count,
         current_timestamp() updated_time
 FROM courses_silver
 GROUP BY instructor

-- COMMAND ----------

CREATE TEMPORARY VIEW courses_sales
 AS SELECT b.title, o.quantity
   FROM (
     SELECT *, explode(courses) AS course
     FROM enrollments_cleaned) o
   INNER JOIN courses_silver b
   ON o.course.course_id = b.course_id;
