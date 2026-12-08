-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Exploring Views

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Katalog `workspace` statt `hive_metastore`. Global Temporary Views gibt es auf Serverless nicht
-- MAGIC (`NOT_SUPPORTED_WITH_SERVERLESS`); die Zellen dazu zeigen den erwarteten Fehler.
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - Free Edition nur Serverless mit Unity Catalog: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
-- MAGIC - Serverless: DBFS eingeschränkt, keine Global Temp Views: https://docs.databricks.com/aws/en/compute/serverless/limitations

-- COMMAND ----------

USE CATALOG workspace;

CREATE TABLE IF NOT EXISTS cars
(id INT, model STRING, brand STRING, year INT);

INSERT INTO cars
VALUES (1, 'Cybertruck', 'Tesla', 2024),
     (2, 'Model S', 'Tesla', 2023),
     (3, 'Model Y', 'Tesla', 2022),
     (4, 'Model X 75D', 'Tesla', 2017),
     (5, 'G-Class G63', 'Mercedes-Benz', 2024),
     (6, 'E-Class E200', 'Mercedes-Benz', 2023),
     (7, 'C-Class C300', 'Mercedes-Benz', 2016),
     (8, 'Everest', 'Ford', 2023),
     (9, 'Puma', 'Ford', 2021),
     (10, 'Focus', 'Ford', 2019)

-- COMMAND ----------

SHOW TABLES

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## View Types

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Stored views

-- COMMAND ----------

CREATE VIEW view_tesla_cars
AS SELECT *
   FROM cars
   WHERE brand = 'Tesla';

-- COMMAND ----------

SHOW TABLES;

-- COMMAND ----------

SELECT * FROM view_tesla_cars;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Temporary views

-- COMMAND ----------

CREATE TEMP VIEW temp_view_cars_brands
AS  SELECT DISTINCT brand
   FROM cars;

SELECT * FROM temp_view_cars_brands;

-- COMMAND ----------

SHOW TABLES;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Global temporary views

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Erwarteter Fehler in der Free Edition: GLOBAL TEMPORARY VIEW wird auf Serverless nicht unterstützt.
-- MAGIC # Auf klassischem Compute liegt die View im Schema global_temp und lebt so lange wie der Cluster.
-- MAGIC try:
-- MAGIC     spark.sql("""
-- MAGIC         CREATE GLOBAL TEMP VIEW global_temp_view_recent_cars
-- MAGIC         AS SELECT * FROM cars
-- MAGIC            WHERE year >= 2022
-- MAGIC            ORDER BY year DESC
-- MAGIC     """)
-- MAGIC except Exception as e:
-- MAGIC     print("Erwarteter Fehler:", str(e).splitlines()[0])

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Buch (nur auf klassischem Compute):
-- MAGIC ```sql
-- MAGIC SELECT * FROM global_temp.global_temp_view_recent_cars;
-- MAGIC SHOW TABLES IN global_temp;
-- MAGIC ```

-- COMMAND ----------

SHOW TABLES;
