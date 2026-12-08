-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Working with Delta Lake Tables

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Änderungen für die Free Edition
-- MAGIC Statt `hive_metastore` nutzt dieses Notebook den Unity-Catalog-Katalog `workspace` (Schema `default`).
-- MAGIC Den Speicherort einer UC-Managed-Table kann man nicht mit `%fs ls` durchsuchen (`DESCRIBE DETAIL` zeigt die `location` in der Free Edition leer, `dbfs:/user/hive/warehouse` ist gesperrt).
-- MAGIC Die `%fs`-Zellen des Buchs sind deshalb durch `DESCRIBE DETAIL` (Spalte `numFiles`) und `DESCRIBE HISTORY` ersetzt.
-- MAGIC
-- MAGIC **Belege** (abgerufen am 08.12.2026):
-- MAGIC - Free Edition nur Serverless mit Unity Catalog: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
-- MAGIC - Serverless: DBFS eingeschränkt, keine Global Temp Views: https://docs.databricks.com/aws/en/compute/serverless/limitations
-- MAGIC - Spark-Properties auf Serverless (fast alle gesperrt): https://docs.databricks.com/aws/en/spark/conf
-- MAGIC - `UNDROP`, 7 Tage Wiederherstellung: https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-undrop-table

-- COMMAND ----------

USE CATALOG workspace

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Creating Tables

-- COMMAND ----------

CREATE TABLE product_info (
  product_id INT,
  product_name STRING,
  category STRING,
  price DOUBLE,
  quantity INT
)
USING DELTA;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Inserting Data

-- COMMAND ----------

INSERT INTO product_info (product_id, product_name, category, price, quantity)
VALUES (1, 'Winter Jacket', 'Clothing', 79.95, 100);


INSERT INTO product_info (product_id, product_name, category, price, quantity)
VALUES
 (2, 'Microwave', 'Kitchen', 249.75, 30),
 (3, 'Board Game', 'Toys', 29.99, 75),
 (4, 'Smartcar', 'Electronics', 599.99, 50);

-- COMMAND ----------

SELECT * FROM product_info

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Exploring the Table Directory

-- COMMAND ----------

DESCRIBE DETAIL product_info

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Buch: %fs ls 'dbfs:/user/hive/warehouse/product_info'
-- MAGIC # Free Edition: Anzahl und Größe der aktuellen Datendateien statt Dateiliste
-- MAGIC display(spark.sql("DESCRIBE DETAIL product_info").select("numFiles", "sizeInBytes"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Updating Delta Lake Tables

-- COMMAND ----------

UPDATE product_info
SET price = price + 10
WHERE product_id = 3

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Buch: %fs ls 'dbfs:/user/hive/warehouse/product_info'
-- MAGIC display(spark.sql("DESCRIBE DETAIL product_info").select("numFiles", "sizeInBytes"))

-- COMMAND ----------

DESCRIBE DETAIL product_info

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Exploring Table History

-- COMMAND ----------

DESCRIBE HISTORY product_info

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Free Edition:** Das Verzeichnis `_delta_log` ist nicht lesbar. Jede Zeile in `DESCRIBE HISTORY` entspricht einer Commit-Datei
-- MAGIC `_delta_log/<version>.json`; `operationMetrics` zeigt, wie viele Dateien der Commit hinzugefügt (`numAddedFiles`) und entfernt (`numRemovedFiles`) hat.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Buch: %fs ls '.../product_info/_delta_log' und %fs head '.../_delta_log/00000000000000000003.json'
-- MAGIC display(spark.sql("DESCRIBE HISTORY product_info").select("version", "operation", "operationParameters", "operationMetrics"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Exploring Delta Time Travel

-- COMMAND ----------

DESCRIBE HISTORY product_info

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Querying Older Versions

-- COMMAND ----------

SELECT * FROM product_info VERSION AS OF 2

-- COMMAND ----------

SELECT * FROM product_info@v2

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Rolling Back to Previous Versions

-- COMMAND ----------

DELETE FROM product_info

-- COMMAND ----------

DESCRIBE HISTORY product_info

-- COMMAND ----------

RESTORE TABLE product_info TO VERSION AS OF 3

-- COMMAND ----------

SELECT * FROM product_info

-- COMMAND ----------

DESCRIBE HISTORY product_info

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Optimizing Delta Lake Tables

-- COMMAND ----------

DESCRIBE DETAIL product_info

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Z-Order Indexing

-- COMMAND ----------

OPTIMIZE product_info
ZORDER BY product_id

-- COMMAND ----------

DESCRIBE DETAIL product_info

-- COMMAND ----------

DESCRIBE HISTORY product_info

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Vacuuming

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Buch: %fs ls 'dbfs:/user/hive/warehouse/product_info'
-- MAGIC display(spark.sql("DESCRIBE DETAIL product_info").select("numFiles", "sizeInBytes"))

-- COMMAND ----------

VACUUM product_info

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Buch: %fs ls 'dbfs:/user/hive/warehouse/product_info'
-- MAGIC display(spark.sql("DESCRIBE DETAIL product_info").select("numFiles", "sizeInBytes"))

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Erwarteter Fehler (auch im Buch): Die Aufbewahrungsfrist von 0 Stunden unterschreitet die Standardfrist von 7 Tagen
-- MAGIC try:
-- MAGIC     spark.sql("VACUUM product_info RETAIN 0 HOURS")
-- MAGIC except Exception as e:
-- MAGIC     print("Erwarteter Fehler:", str(e).splitlines()[0])

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Free Edition:** Das Buch schaltet die Prüfung mit `SET spark.databricks.delta.retentionDurationCheck.enabled = false` ab.
-- MAGIC Auf Serverless ist diese Spark-Konfiguration gesperrt (`CONFIG_NOT_AVAILABLE`). Stattdessen setzt man die Aufbewahrungsfrist
-- MAGIC als Tabelleneigenschaft herunter. Nur für die Demo: In Produktion zerstört das die Time-Travel-Historie.

-- COMMAND ----------

ALTER TABLE product_info SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 0 hours')

-- COMMAND ----------

VACUUM product_info RETAIN 0 HOURS

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Buch: %fs ls 'dbfs:/user/hive/warehouse/product_info'
-- MAGIC display(spark.sql("DESCRIBE DETAIL product_info").select("numFiles", "sizeInBytes"))

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Erwarteter Fehler (auch im Buch): Die Dateien der alten Version wurden durch VACUUM gelöscht
-- MAGIC try:
-- MAGIC     spark.sql("SELECT * FROM product_info@v1").collect()
-- MAGIC except Exception as e:
-- MAGIC     print("Erwarteter Fehler:", str(e).splitlines()[0])

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Dropping Delta Lake Tables

-- COMMAND ----------

DROP TABLE product_info

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Free Edition:** Statt `%fs ls` auf das Tabellenverzeichnis: Eine gelöschte UC-Managed-Table bleibt standardmäßig 7 Tage wiederherstellbar (`UNDROP TABLE`),
-- MAGIC danach entfernt Databricks die Dateien.

-- COMMAND ----------

SHOW TABLES DROPPED
