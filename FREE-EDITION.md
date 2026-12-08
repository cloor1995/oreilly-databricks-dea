# Notebooks in der Databricks Free Edition

Branch `main` dieses Forks (Originalstand des Buchs: Commit `229fd74`). Die Buch-Notebooks (Derar Alhussein, *Databricks Certified Data Engineer Associate Study Guide*, O'Reilly)
setzen den Hive Metastore und DBFS-Pfade voraus. Die Free Edition ist nur Serverless mit Unity Catalog. Umgestellt ist nur der Unterbau
(Setup, Daten, Pfade, Trigger, Pipeline-Syntax); Aufgabentexte und Übungslogik sind wie im Buch. Jedes umgestellte Notebook hat oben eine
Zelle „Änderungen für die Free Edition“ mit Doku-Belegen.

Prüfungsziele: Exam Guide *Databricks Certified Data Engineer Associate*, Fassung 06.08.2026.

Status: `läuft` = unverändert lauffähig, `angepasst` = Unterbau umgestellt und als Serverless-Job (Kap. 6: Pipeline) fehlerfrei getestet,
`veraltet` = Inhalt in der Free Edition grundsätzlich nicht ausführbar oder für die Prüfung 2026 überholt.

<!-- STATUS-TABELLE: maschinenlesbar, eine Zeile je Notebook -->
| Notebook | Prüfungsziele | Status | Hinweis |
|---|---|---|---|
| Chapter 1 - Getting Started with Databricks/Demo Notebook | – | angepasst | `%fs ls` → `dbutils.fs.ls` (die `%fs`-Magie meldet auf Serverless „Scala is not yet supported“) |
| Chapter 2 - Managing Data with Delta Lake/2.1 - Delta Lake | 1.1, 6.4 | angepasst | Katalog `workspace` (Schema `default` wie im Buch); `%fs ls` auf Tabellenordner → `DESCRIBE DETAIL`/`DESCRIBE HISTORY`; `SET spark.databricks.delta.retentionDurationCheck.enabled` gesperrt, VACUUM 0 Stunden als erwarteter Fehler |
| Chapter 3 - Mastering Relational Entities in Databricks/3.1 - Databases and Tables | 7.1, 3.6 | angepasst | Katalog `workspace`; External Tables und Schemas mit `LOCATION` brauchen eine External Location (gibt es in der Free Edition nicht) → erwarteter Fehler, Buchcode als Text daneben; `UNDROP` statt `%fs ls`. Nicht wiederholbar: vor erneutem Lauf `new_default` löschen (wie im Buch) |
| Chapter 3 - Mastering Relational Entities in Databricks/3.2A - Views | 7.1, 3.6 | angepasst | Global Temp Views auf Serverless nicht unterstützt → erwarteter Fehler |
| Chapter 3 - Mastering Relational Entities in Databricks/3.2B - Views (Session 2) | 7.1, 3.6 | angepasst | wie 3.2A; Temp View aus 3.2A ist in einer neuen Session ohnehin weg |
| Chapter 4 - Transforming Data with Apache Spark/4.1 - Querying Files | 2.7, 3.2–3.4 | angepasst | Volume-Pfad statt `${dataset.school}`, `_metadata.file_path` statt `input_file_name()`; External Table über CSV und `REFRESH TABLE` als erwarteter Fehler, Ersatz Temp View |
| Chapter 4 - Transforming Data with Apache Spark/4.2 - Writing to Tables | 2.7, 3.2–3.4 | angepasst | Volume-Pfad statt `${dataset.school}` |
| Chapter 4 - Transforming Data with Apache Spark/4.3 - Advanced Transformations | 2.7, 3.2–3.4 | angepasst | Volume-Pfad statt `${dataset.school}` |
| Chapter 4 - Transforming Data with Apache Spark/4.4 - Higher Order Functions | 2.7, 3.2–3.4 | angepasst | nur Setup |
| Chapter 4 - Transforming Data with Apache Spark/4.5 - SQL UDFs | 2.7, 3.2–3.4 | angepasst | nur Setup |
| Chapter 5 - Processing Incremental Data/5.1 - Structured Streaming | 2.1, 2.3, 3.1 | angepasst | `availableNow` statt `processingTime`, Stream nach neuen Daten neu starten; `display_stream()` mit Checkpoint |
| Chapter 5 - Processing Incremental Data/5.2 - Auto Loader | 2.1, 2.3, 3.1 | angepasst | `availableNow`, Schema- und Checkpoint-Pfad im Volume |
| Chapter 5 - Processing Incremental Data/5.3 - Medallion Architecture | 2.1, 2.3, 3.1 | angepasst | `availableNow` je Schicht, `_metadata.file_path` statt `input_file_name()` |
| Chapter 6 - Building Production Pipelines/6.1 - Delta Live Tables | 3.6, 3.7 | angepasst | Pipeline-Quellcode: `STREAM read_files`, ohne `LIVE.`, `CREATE OR REFRESH MATERIALIZED VIEW` |
| Chapter 6 - Building Production Pipelines/6.2 - Output Exploration | 3.6, 3.7 | angepasst | `event_log()` statt `system/events` im DBFS |
| Chapter 6 - Building Production Pipelines/6.3 - Land New Data | 3.6, 3.7 | angepasst | Volume-Pfad statt `${dataset.school}` |
| Chapter 6 - Building Production Pipelines/6.4 - CDC Pipeline | 3.6, 3.7 | angepasst | `CREATE FLOW ... AUTO CDC INTO` statt `APPLY CHANGES INTO`, `CREATE TEMPORARY VIEW` |
| Chapter 8 - Implementing Data Governance/Managing Permissions | 7.1, 7.2 | angepasst | Hive-Table-ACL-Teil auskommentiert und als „veraltet für die Prüfung 2026“ markiert; darunter Unity-Catalog-Fassung (`USE SCHEMA`, `CREATE TABLE`, Gruppe `account users`), die läuft. Nicht wiederholbar (`CREATE TABLE` ohne `IF NOT EXISTS`, wie im Buch) |
| Chapter 8 - Implementing Data Governance/Unity Catalog in Action | 7.1, 7.2 | läuft | schon im Buch Unity Catalog; nur der Testlauf ersetzt `hr_catalog` durch einen Testkatalog |

Kapitel 7 (Databricks SQL, Abfragen auf `workspace.school_dlt_db`) ist mitgetestet, hat aber keine eigene Zuordnung zu Prüfungszielen.

Kapitel 2 und 3 nutzen wie im Buch das Schema `default` (jetzt `workspace.default`), weil es dort genau um das Standardschema geht.
Kapitel 4 bis 6 arbeiten in `workspace.dea_book` bzw. im Pipeline-Schema `workspace.school_dlt_db`.

## Einrichtung

1. Schema und Volume: `CREATE SCHEMA IF NOT EXISTS workspace.dea_book; CREATE VOLUME IF NOT EXISTS workspace.dea_book.school;`
2. Datensatz einmal per HTTPS laden (öffentlicher Bucket, Liste:
   `https://dalhussein-books.s3.amazonaws.com/?list-type=2&prefix=DEA-Book/datasets/school/v1/`) und hochladen:
   `databricks fs cp -r v1 dbfs:/Volumes/workspace/dea_book/school/v1 --profile <profil>`.
   Ausgehendes Internet ist in der Free Edition auf wenige Domains beschränkt, deshalb lädt das Setup nicht selbst aus S3.
3. Die Notebooks rufen `%run ../Includes/School-Setup-FreeEdition` auf. Es kopiert `v1/` nach `/Volumes/workspace/dea_book/school/dataset`
   (Arbeitskopie) und legt Checkpoints unter `/Volumes/workspace/dea_book/school/checkpoints` ab. Mit dem Widget `clean=1` setzt es alles
   zurück; die Quelle `v1/` bleibt. Wie im Buch löscht `clean_up()` auch das Pipeline-Schema `school_dlt_db` samt verstecktem
   Event Log; die Pipeline braucht danach einen Full Refresh.
4. Kapitel 6: Pipeline mit Katalog `workspace`, Schema `school_dlt_db`, Serverless; Quellcode `6.1 - Delta Live Tables`, später zusätzlich
   `6.4 - CDC Pipeline`.

## Test

`uv run tools/free_edition_test.py --profile dbx-free --user <workspace-user> --chapters 4 5 6 --clean`

Kopiert die Notebooks in `/Workspace/Users/<user>/_claude_test/oreilly-dea-free-edition`, ersetzt dabei den Katalog `workspace` durch den
Testkatalog `claude_test_dea` und führt sie als einmaligen Serverless-Job aus (Kap. 6 mit einer Test-Pipeline). Der Katalog `workspace`
bleibt leer, bis man die Notebooks selbst ausführt.
