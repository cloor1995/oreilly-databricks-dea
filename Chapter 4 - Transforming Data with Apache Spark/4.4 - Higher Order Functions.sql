-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Working with Higher-Order Functions

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Aufgaben und Abfragen sind wie im Buch; geändert ist nur der Unterbau.
-- MAGIC - Setup: `%run ../Includes/School-Setup-FreeEdition` statt `School-Setup`. Tabellen liegen in `workspace.dea_book` statt im `hive_metastore`.
-- MAGIC - Sonst keine Änderung.
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - Free Edition nur Serverless mit Unity Catalog: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations

-- COMMAND ----------

-- MAGIC %md-sandbox
-- MAGIC
-- MAGIC <div  style="text-align: center;">
-- MAGIC   <img src="https://raw.githubusercontent.com/derar-alhussein/oreilly-databricks-dea/main/Includes/Images/school_schema.png" alt="School Schema">
-- MAGIC </div>

-- COMMAND ----------

-- MAGIC %run ../Includes/School-Setup-FreeEdition

-- COMMAND ----------

SELECT * FROM enrollments

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Filter Function

-- COMMAND ----------

SELECT
enroll_id,
courses,
FILTER (courses, course -> course.discount_percent >= 60) AS highly_discounted_courses
FROM enrollments

-- COMMAND ----------

SELECT enroll_id, highly_discounted_courses
FROM (
 SELECT
   enroll_id,
   courses,
   FILTER (courses, course -> course.discount_percent >= 60) AS highly_discounted_courses
 FROM enrollments)
WHERE size(highly_discounted_courses) > 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Transform Function

-- COMMAND ----------

SELECT
  enroll_id,
  courses,
  TRANSFORM (courses, course -> ROUND(course.subtotal * 1.2, 2) ) AS courses_after_tax
FROM enrollments;

-- COMMAND ----------

SELECT
  enroll_id,
  courses,
  TRANSFORM (
    courses,
    course -> (course.course_id,
              ROUND(course.subtotal * 1.2, 2) AS subtotal_with_tax)
  ) AS courses_after_tax
FROM enrollments;
