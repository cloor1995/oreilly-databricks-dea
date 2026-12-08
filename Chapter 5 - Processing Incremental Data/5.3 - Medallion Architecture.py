# Databricks notebook source
# MAGIC %md
# MAGIC # Building Medallion Architectures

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
# MAGIC - Setup: `%run ../Includes/School-Setup-FreeEdition`. Tabellen liegen in `workspace.dea_book`, Checkpoints im Volume.
# MAGIC - Jede Schicht läuft als Stream mit `trigger(availableNow=True)` und steckt in einer Funktion (`process_bronze`, `process_silver`, `process_gold`).
# MAGIC   Im Buch laufen Bronze und Silber dauerhaft und reichen neue Daten selbst weiter; hier ruft man nach `load_new_data()` die Funktionen der Reihe nach erneut auf.
# MAGIC - `input_file_name()` gibt es in Unity Catalog nicht (seit DBR 13.3 veraltet). Ersatz ist die versteckte Spalte `_metadata.file_path`.
# MAGIC
# MAGIC **Belege** (abgerufen am 08.12.2026):
# MAGIC - Unterstützte Trigger auf Serverless: https://docs.databricks.com/aws/en/compute/serverless/limitations
# MAGIC - `input_file_name()` nicht in Unity Catalog: https://docs.databricks.com/aws/en/sql/language-manual/functions/input_file_name
# MAGIC - Spalte `_metadata`: https://docs.databricks.com/aws/en/ingestion/file-metadata-column
# COMMAND ----------

# MAGIC %run ../Includes/School-Setup-FreeEdition

# COMMAND ----------

files = dbutils.fs.ls(f"{dataset_school}/enrollments-json-raw")
display(files)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Establishing the bronze layer

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Configuring Auto Loader

# COMMAND ----------

import pyspark.sql.functions as F

def process_bronze():
    (spark.readStream
               .format("cloudFiles")
               .option("cloudFiles.format", "json")
               .option("cloudFiles.inferColumnTypes","true")
               .option("cloudFiles.schemaLocation", f"{checkpoint_path}/enrollments_bronze")
               .load(f"{dataset_school}/enrollments-json-raw")
               .select("*",
                       F.current_timestamp().alias("arrival_time"),
                       F.col("_metadata.file_path").alias("source_file"))  # Buch: F.input_file_name()
         .writeStream
               .format("delta")
               .option("checkpointLocation", f"{checkpoint_path}/enrollments_bronze")
               .outputMode("append")
               .trigger(availableNow=True)
               .table("enrollments_bronze")
               .awaitTermination()
    )

process_bronze()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM enrollments_bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(1) FROM enrollments_bronze

# COMMAND ----------

load_new_data()
process_bronze()  # Free Edition: Bronze-Stream erneut starten

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(1) FROM enrollments_bronze

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Creating a static lookup table

# COMMAND ----------

students_lookup_df = (spark.read
                       .format("json")
                       .load(f"{dataset_school}/students-json"))

# COMMAND ----------

display(students_lookup_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transitioning to the silver layer

# COMMAND ----------

enrollments_enriched_df = (spark.readStream
     .table("enrollments_bronze")
     .where("quantity > 0")
     .withColumn("formatted_timestamp", F.from_unixtime("enroll_timestamp", "yyyy-MM-dd HH:mm:ss").cast("timestamp") )
     .join(students_lookup_df, "student_id")
     .select("enroll_id", "quantity", "student_id", "email", "formatted_timestamp", "courses")
)

# COMMAND ----------

def process_silver():
    (enrollments_enriched_df.writeStream
                           .format("delta")
                           .option("checkpointLocation", f"{checkpoint_path}/enrollments_silver")
                           .outputMode("append")
                           .trigger(availableNow=True)
                           .table("enrollments_silver")
                           .awaitTermination())

process_silver()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM enrollments_silver

# COMMAND ----------

load_new_data()
process_bronze()  # Free Edition: Streams der Reihe nach erneut starten
process_silver()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(1) FROM enrollments_silver

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advancing to the gold layer

# COMMAND ----------

enrollments_agg_df = (spark.readStream
                            .table("enrollments_silver")
                            .withColumn("day", F.date_trunc("DD", "formatted_timestamp"))
                            .groupBy("student_id", "email", "day")
                            .agg(F.sum("quantity").alias("courses_counts"))
                            .select("student_id", "email", "day", "courses_counts")
)

# COMMAND ----------

def process_gold():
    (enrollments_agg_df.writeStream
                       .format("delta")
                       .outputMode("complete")
                       .option("checkpointLocation", f"{checkpoint_path}/daily_student_courses")
                       .trigger(availableNow=True)
                       .table("daily_student_courses")
                       .awaitTermination())

process_gold()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM daily_student_courses

# COMMAND ----------

load_new_data()
process_bronze()  # Free Edition: Streams der Reihe nach erneut starten
process_silver()
process_gold()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM daily_student_courses

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Stopping active streams

# COMMAND ----------

for s in spark.streams.active:
   print("Stopping stream: " + s.id)
   s.stop()
   s.awaitTermination()
