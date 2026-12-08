-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## View Types

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Katalog `workspace` statt `hive_metastore`. Die Temp View `temp_view_cars_brands` aus 3.2A fehlt hier,
-- MAGIC weil jedes Notebook eine eigene Spark-Session hat. Global Temporary Views gibt es auf Serverless nicht, deshalb entfallen deren Zellen.
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - Free Edition nur Serverless mit Unity Catalog: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
-- MAGIC - Serverless: DBFS eingeschränkt, keine Global Temp Views: https://docs.databricks.com/aws/en/compute/serverless/limitations

-- COMMAND ----------

USE CATALOG workspace;

SHOW TABLES;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Global temporary views

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Buch (nur auf klassischem Compute, dort sieht eine zweite Session die Global Temp View aus 3.2A):
-- MAGIC ```sql
-- MAGIC SHOW TABLES IN global_temp;
-- MAGIC SELECT * FROM global_temp.global_temp_view_recent_cars;
-- MAGIC ```

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Dropping Views

-- COMMAND ----------

DROP VIEW view_tesla_cars;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Buch (nur auf klassischem Compute):
-- MAGIC ```sql
-- MAGIC DROP VIEW global_temp.global_temp_view_recent_cars;
-- MAGIC ```

-- COMMAND ----------

DROP TABLE cars
