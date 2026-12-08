# Databricks notebook source
# MAGIC %md
# MAGIC # School-Setup für die Databricks Free Edition
# MAGIC
# MAGIC Ersetzt `Includes/School-Setup` (Buchfassung, Hive Metastore + DBFS). Die Kapitel-Notebooks rufen dieses Notebook mit
# MAGIC `%run ../Includes/School-Setup-FreeEdition` auf. Es ist wiederholbar: Mehrfaches Ausführen legt nichts doppelt an.
# MAGIC
# MAGIC ## Änderungen für die Free Edition
# MAGIC
# MAGIC | Buch | Free Edition | Grund |
# MAGIC |---|---|---|
# MAGIC | `USE CATALOG hive_metastore`, Schema `DE_Associate_School` | Katalog `workspace`, Schema `dea_book` | Free Edition ist nur Serverless mit Unity Catalog |
# MAGIC | Datensatz von `s3://dalhussein-books/...` nach `dbfs:/mnt/DE-Associate-Book/datasets/school` | Volume `workspace.dea_book.school`: Quelle `v1/`, Arbeitskopie `dataset/` | DBFS-Zugriff auf Serverless eingeschränkt, ausgehendes Internet nur zu wenigen Domains |
# MAGIC | Checkpoints unter `dbfs:/mnt/DEA-Book/checkpoints` | `/Volumes/workspace/dea_book/school/checkpoints` | wie oben |
# MAGIC | `spark.conf.set("dataset.school", ...)` und `${dataset.school}` in SQL | Variable `dataset_school` in Python, Volume-Pfad direkt in SQL | `${var}`-Referenzen sind auf Serverless nicht unterstützt |
# MAGIC | `clean_up()` löscht das ganze Schema | `clean_up()` löscht Tabellen, Views, Funktionen, Arbeitskopie und Checkpoints; die Quelle `v1/` bleibt | das Volume liegt im selben Schema |
# MAGIC
# MAGIC Die Quelle `v1/` wurde am 08.12.2026 einmal per HTTPS aus dem öffentlichen Bucket geladen
# MAGIC (`https://dalhussein-books.s3.amazonaws.com/DEA-Book/datasets/school/v1/...`, 51 Dateien, 4,5 MB) und mit
# MAGIC `databricks fs cp -r` ins Volume kopiert.
# MAGIC
# MAGIC **Belege** (abgerufen am 08.12.2026):
# MAGIC - Free Edition: nur Serverless, ausgehender Internetzugang auf vertrauenswürdige Domains beschränkt: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
# MAGIC - Serverless: DBFS-Zugriff eingeschränkt (Volumes nutzen), `${var}`-Referenzen nicht unterstützt: https://docs.databricks.com/aws/en/compute/serverless/limitations
# MAGIC - Volumes: https://docs.databricks.com/aws/en/volumes/

# COMMAND ----------

catalog_name = "workspace"
db_name = "dea_book"              # Buch: hive_metastore.DE_Associate_School
dlt_db_name = "school_dlt_db"     # Zielschema der Pipeline aus Kapitel 6
volume_name = "school"

volume_path = f"/Volumes/{catalog_name}/{db_name}/{volume_name}"
data_source_uri = f"{volume_path}/v1"             # unveränderte Kopie des Buch-Datensatzes
dataset_school = f"{volume_path}/dataset"         # Arbeitskopie, Buch: dbfs:/mnt/DE-Associate-Book/datasets/school
checkpoint_path = f"{volume_path}/checkpoints"    # Buch: dbfs:/mnt/DEA-Book/checkpoints

spark.sql(f"USE CATALOG {catalog_name}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {db_name}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {db_name}.{volume_name}")

# COMMAND ----------

import os

def path_exists(path):
    # Volumes sind auf Serverless als lokales Dateisystem eingebunden
    return os.path.exists(path)

# COMMAND ----------

def clean_up():
    print("Removing Checkpoints ...")
    dbutils.fs.rm(checkpoint_path, True)
    print(f"Dropping tables, views and functions in {catalog_name}.{db_name} ...")
    objects = spark.sql(f"""
        SELECT table_name, table_type FROM {catalog_name}.information_schema.tables
        WHERE table_schema = '{db_name}'""").collect()
    for row in objects:
        kind = "VIEW" if "VIEW" in row.table_type.upper() else "TABLE"
        spark.sql(f"DROP {kind} IF EXISTS {catalog_name}.{db_name}.`{row.table_name}`")
    for row in spark.sql(f"SHOW USER FUNCTIONS IN {catalog_name}.{db_name}").collect():
        spark.sql(f"DROP FUNCTION IF EXISTS {row.function}")
    print("Dropping DLT database ...")
    spark.sql(f"DROP SCHEMA IF EXISTS {catalog_name}.{dlt_db_name} CASCADE")
    print("Removing Dataset (working copy) ...")
    dbutils.fs.rm(dataset_school, True)
    print("Done")

# COMMAND ----------

try:
    clean = int(dbutils.widgets.get("clean"))
except:
    clean = 0

if clean:
    clean_up()

# COMMAND ----------

def download_dataset(source, target):
    if not path_exists(source):
        raise FileNotFoundError(
            f"Quelle {source} fehlt. Den Datensatz einmal per HTTPS laden und mit "
            f"'databricks fs cp -r v1 dbfs:{source}' ins Volume kopieren (siehe FREE-EDITION.md).")
    files = dbutils.fs.ls(source)

    for f in files:
        name = f.name.rstrip("/")
        source_path = f"{source}/{name}"
        target_path = f"{target}/{name}"
        if not path_exists(target_path):
            print(f"Copying {name} ...")
            dbutils.fs.cp(source_path, target_path, True)

# COMMAND ----------

def get_index(dir):
    files = dbutils.fs.ls(dir)
    index = 0
    if files:
        file = max(files).name
        index = int(file.rsplit('.', maxsplit=1)[0])
    return index+1

# COMMAND ----------

# Structured Streaming
streaming_dir = f"{dataset_school}/enrollments-json-streaming"
raw_dir = f"{dataset_school}/enrollments-json-raw"

def load_file(current_index):
    latest_file = f"{str(current_index).zfill(2)}.json"
    print(f"Loading {latest_file} file to the school dataset")
    dbutils.fs.cp(f"{streaming_dir}/{latest_file}", f"{raw_dir}/{latest_file}")


def load_new_data(all=False):
    index = get_index(raw_dir)
    if index >= 10:
        print("No more data to load\n")

    elif all == True:
        while index <= 10:
            load_file(index)
            index += 1
    else:
        load_file(index)
        index += 1

# COMMAND ----------

import uuid

def display_stream(df):
    # Free Edition: display() eines Streams braucht auf Serverless einen expliziten Checkpoint
    # (sonst TEMP_CHECKPOINT_LOCATION_NOT_SUPPORTED). Ein neuer Pfad pro Aufruf zeigt jeweils alle Daten von Anfang an.
    display(df, checkpointLocation=f"{checkpoint_path}/_display/{uuid.uuid4().hex}")

# COMMAND ----------

# DLT (heute: Lakeflow Declarative Pipelines)
streaming_enrollments_dir = f"{dataset_school}/enrollments-dlt-streaming"
streaming_courses_dir = f"{dataset_school}/courses-streaming"

raw_enrollments_dir = f"{dataset_school}/enrollments-dlt-raw"
raw_courses_dir = f"{dataset_school}/courses-cdc"

def load_json_file(current_index):
    latest_file = f"{str(current_index).zfill(2)}.json"
    print(f"Loading {latest_file} enrollments file to the school dataset")
    dbutils.fs.cp(f"{streaming_enrollments_dir}/{latest_file}", f"{raw_enrollments_dir}/{latest_file}")
    print(f"Loading {latest_file} courses file to the school dataset")
    dbutils.fs.cp(f"{streaming_courses_dir}/{latest_file}", f"{raw_courses_dir}/{latest_file}")


def load_new_json_data(all=False):
    index = get_index(raw_enrollments_dir)
    if index >= 10:
        print("No more data to load\n")

    elif all == True:
        while index <= 10:
            load_json_file(index)
            index += 1
    else:
        load_json_file(index)
        index += 1

# COMMAND ----------

#clean_up()

# COMMAND ----------

download_dataset(data_source_uri, dataset_school)

spark.sql(f"USE SCHEMA {db_name}")
print()
print(f"Schema name: {catalog_name}.{db_name}")
print(f"Dataset path: {dataset_school}")
