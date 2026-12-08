# Databricks notebook source
# MAGIC %md
# MAGIC # Implementing Structured Streaming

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
# MAGIC - Setup: `%run ../Includes/School-Setup-FreeEdition` statt `School-Setup`. Tabellen liegen in `workspace.dea_book`, Checkpoints im Volume (`checkpoint_path` = `/Volumes/workspace/dea_book/school/checkpoints`) statt unter `dbfs:/mnt`.
# MAGIC - Trigger: Serverless erlaubt nur `availableNow` (empfohlen) und `once`. `processingTime` und der Standard-Trigger brechen mit
# MAGIC   `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED` ab. Der Stream verarbeitet alle neuen Daten und stoppt; nach neuen Daten startet man ihn erneut
# MAGIC   (im Buch läuft er dauerhaft weiter).
# MAGIC - `display()` eines Streams braucht einen expliziten Checkpoint; die Hilfsfunktion `display_stream()` aus dem Setup setzt ihn.
# MAGIC   SQL-Zellen auf einer Streaming-View laufen deshalb über `spark.sql()` in `display_stream()`. Die Buchfassung steht jeweils als Kommentar darüber.
# MAGIC
# MAGIC **Belege** (abgerufen am 08.12.2026):
# MAGIC - Unterstützte Trigger auf Serverless: https://docs.databricks.com/aws/en/compute/serverless/limitations
# MAGIC - Trigger-Intervalle, `availableNow`: https://docs.databricks.com/aws/en/structured-streaming/triggers
# MAGIC - Volumes statt DBFS: https://docs.databricks.com/aws/en/volumes/
# COMMAND ----------

# MAGIC %run ../Includes/School-Setup-FreeEdition

# COMMAND ----------

stream_df = spark.readStream.table("courses")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming Data Manipulations in SQL

# COMMAND ----------

stream_df.createOrReplaceTempView("courses_streaming_tmp_vw")

# COMMAND ----------

# Buch: %sql SELECT * FROM courses_streaming_tmp_vw
display_stream(spark.sql("SELECT * FROM courses_streaming_tmp_vw"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Applying transformations

# COMMAND ----------

# Buch: %sql SELECT instructor, count(course_id) AS total_courses FROM courses_streaming_tmp_vw GROUP BY instructor
display_stream(spark.sql("""
    SELECT instructor, count(course_id) AS total_courses
    FROM courses_streaming_tmp_vw
    GROUP BY instructor
"""))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT *
# MAGIC -- FROM courses_streaming_tmp_vw
# MAGIC -- ORDER BY instructor

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Persisting streaming data

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW instructor_counts_tmp_vw AS (
# MAGIC  SELECT instructor, count(course_id) AS total_courses
# MAGIC  FROM courses_streaming_tmp_vw
# MAGIC  GROUP BY instructor
# MAGIC )

# COMMAND ----------

result_stream_df = spark.table("instructor_counts_tmp_vw")

# COMMAND ----------

# Buch: .trigger(processingTime='3 seconds'), Checkpoint dbfs:/mnt/DEA-Book/checkpoints/instructor_counts
(result_stream_df.writeStream
                 .trigger(availableNow=True)
                 .outputMode("complete")
                 .option("checkpointLocation", f"{checkpoint_path}/instructor_counts")
                 .table("instructor_counts")
                 .awaitTermination()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM instructor_counts

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO courses
# MAGIC values ("C16", "Generative AI", "Pierre B.", "Computer Science", 25),
# MAGIC        ("C17", "Embedded Systems", "Julia S.", "Computer Science", 30),
# MAGIC        ("C18", "Virtual Reality", "Bernard M.", "Computer Science", 35)

# COMMAND ----------

# Free Edition: Der Stream läuft nicht dauerhaft, also erneut starten, damit er die neuen Kurse verarbeitet
(result_stream_df.writeStream
                 .trigger(availableNow=True)
                 .outputMode("complete")
                 .option("checkpointLocation", f"{checkpoint_path}/instructor_counts")
                 .table("instructor_counts")
                 .awaitTermination()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM instructor_counts

# COMMAND ----------

# MAGIC %md
# MAGIC #### Incremental batch processing

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO courses
# MAGIC values ("C19", "Compiler Design", "Sophie B.", "Computer Science", 25),
# MAGIC        ("C20", "Signal Processing", "Sam M.", "Computer Science", 30),
# MAGIC        ("C21", "Operating Systems", "Mark H.", "Computer Science", 35)

# COMMAND ----------

(result_stream_df.writeStream
                 .trigger(availableNow=True)
                 .outputMode("complete")
                 .option("checkpointLocation", f"{checkpoint_path}/instructor_counts")
                 .table("instructor_counts")
                 .awaitTermination()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(1) FROM instructor_counts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming Data Manipulations in Python

# COMMAND ----------

import pyspark.sql.functions as F

output_stream_df = (stream_df.groupBy("instructor")
                   .agg(F.count("course_id").alias("total_courses")))

# COMMAND ----------

# Buch: display(output_stream_df)
display_stream(output_stream_df)

# COMMAND ----------

(output_stream_df.writeStream
                 .trigger(availableNow=True)
                 .outputMode("complete")
                 .option("checkpointLocation", f"{checkpoint_path}/instructor_counts_py")
                 .table("instructor_counts_py")
                 .awaitTermination()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM instructor_counts_py

# COMMAND ----------

instructor_counts_df = spark.read.table("instructor_counts_py")

display(instructor_counts_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stopping active streams
# MAGIC **Free Edition:** Die Anzeige-Streams aus `display_stream()` laufen weiter, bis man sie stoppt.

# COMMAND ----------

for s in spark.streams.active:
   print("Stopping stream: " + s.id)
   s.stop()
   s.awaitTermination()
