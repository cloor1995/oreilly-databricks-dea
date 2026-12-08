# /// script
# requires-python = ">=3.10"
# ///
"""Testlauf der Free-Edition-Anpassung auf Databricks Serverless.

Kopiert alle Kapitel-Notebooks in einen Workspace-Ordner und ersetzt dabei den Katalog `workspace`
durch einen Testkatalog. So bleibt der echte Katalog leer, bis man die Notebooks selbst ausführt.
Legt eine Test-Pipeline (Kapitel 6.1 + 6.4) an und startet alle Notebooks, die Pipeline und die
SQL-Dateien der Kapitel 7 und 8 als einmaligen Job in Buchreihenfolge. Am Ende steht pro Aufgabe
das Ergebnis, bei Fehlern mit Fehlermeldung.

Aufruf (Databricks CLI muss eingerichtet sein):
    uv run tools/free_edition_test.py --profile dbx-free --user <workspace-user> [--chapters 4 5 6] [--clean]
"""
import argparse
import json
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

# (Workspace-Pfad relativ zum Testordner ohne Endung, Typ); Reihenfolge = Buchreihenfolge
NOTEBOOKS = [
    "Chapter 1 - Getting Started with Databricks/Demo Notebook",
    "Chapter 2 - Managing Data with Delta Lake/2.1 - Delta Lake",
    "Chapter 3 - Mastering Relational Entities in Databricks/3.1 - Databases and Tables",
    "Chapter 3 - Mastering Relational Entities in Databricks/3.2A - Views",
    "Chapter 3 - Mastering Relational Entities in Databricks/3.2B - Views (Session 2)",
    "Chapter 4 - Transforming Data with Apache Spark/4.1 - Querying Files",
    "Chapter 4 - Transforming Data with Apache Spark/4.2 - Writing to Tables",
    "Chapter 4 - Transforming Data with Apache Spark/4.3 - Advanced Transformations",
    "Chapter 4 - Transforming Data with Apache Spark/4.4 - Higher Order Functions",
    "Chapter 4 - Transforming Data with Apache Spark/4.5 - SQL UDFs",
    "Chapter 5 - Processing Incremental Data/5.1 - Structured Streaming",
    "Chapter 5 - Processing Incremental Data/5.2 - Auto Loader",
    "Chapter 5 - Processing Incremental Data/5.3 - Medallion Architecture",
    "Chapter 6 - Building Production Pipelines/6.3 - Land New Data",
]
PIPELINE_SOURCES = [
    "Chapter 6 - Building Production Pipelines/6.1 - Delta Live Tables",
    "Chapter 6 - Building Production Pipelines/6.4 - CDC Pipeline",
]
AFTER_PIPELINE_NOTEBOOKS = ["Chapter 6 - Building Production Pipelines/6.2 - Output Exploration"]
SQL_FILES = [
    "Chapter 7 - Exploring Databricks SQL/Example SQL Query.sql",
    "Chapter 7 - Exploring Databricks SQL/Dashboard Data Source.sql",
    "Chapter 8 - Implementing Data Governance/Managing Permissions.sql",
    "Chapter 8 - Implementing Data Governance/Unity Catalog in Action.sql",
]
COPY_DIRS = [p for p in REPO.iterdir() if p.is_dir() and (p.name.startswith("Chapter") or p.name == "Includes")]


def cli(args, profile, check=True):
    res = subprocess.run(["databricks", *args, "--profile", profile], capture_output=True, text=True, encoding="utf-8")
    if check and res.returncode != 0:
        sys.exit(f"Fehler bei databricks {' '.join(args)}:\n{res.stderr or res.stdout}")
    return res.stdout


def cli_json(args, profile):
    return json.loads(cli([*args, "-o", "json"], profile))


def sql(statement, profile):
    cli(["experimental", "aitools", "tools", "query", statement], profile)


def substitute(text, catalog):
    """Ersetzt nur Katalogverweise auf `workspace`, nicht /Workspace/... oder Fließtext."""
    text = re.sub(r"(?<=USE CATALOG )workspace\b", catalog, text)
    text = re.sub(r"(?<=/Volumes/)workspace(?=/)", catalog, text)
    text = re.sub(r'(?<=catalog_name = ")workspace(?=")', catalog, text)
    text = re.sub(r"(?<![\w/`.])workspace(?=\.\w)", catalog, text)
    text = re.sub(r"\bhr_catalog\b", f"{catalog}_hr", text)
    # Die Testkopie liest den Datensatz aus der echten Quelle (nur lesend), statt ihn ein zweites Mal hochzuladen
    text = text.replace('data_source_uri = f"{volume_path}/v1"',
                        'data_source_uri = "/Volumes/workspace/dea_book/school/v1"  # Test: echte Quelle, nur lesend')
    return text


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--profile", required=True)
    ap.add_argument("--user", required=True, help="Workspace-User, z. B. name@example.com")
    ap.add_argument("--catalog", default="claude_test_dea")
    ap.add_argument("--reset", action="store_true", help="Testkatalog vorher löschen und neu anlegen")
    ap.add_argument("--only", nargs="*", help="Nur Notebooks, deren Pfad einen dieser Texte enthält (ohne Pipeline/SQL)")
    ap.add_argument("--chapters", nargs="*",
                    help="Nur diese Kapitel, z. B. 4 5 6; mit 6 auch Pipeline und 6.2, ohne SQL-Dateien")
    ap.add_argument("--clean", action="store_true",
                    help="Erste Aufgabe: School-Setup-FreeEdition mit clean=1 im Testkatalog (statt den Katalog zu löschen)")
    args = ap.parse_args()

    if not args.catalog.startswith(("claude_test_", "test_")):
        sys.exit("Sicherheitsgrenze: Der Testkatalog muss mit claude_test_ oder test_ beginnen.")

    ws_dir = f"/Workspace/Users/{args.user}/_claude_test/oreilly-dea-free-edition"
    cat = args.catalog

    # 1. Kopie mit Testkatalog erzeugen und hochladen
    with tempfile.TemporaryDirectory() as tmp:
        for d in COPY_DIRS:
            shutil.copytree(d, Path(tmp) / d.name)
        for f in Path(tmp).rglob("*"):
            if f.suffix in {".py", ".sql", ".ipynb"}:
                f.write_text(substitute(f.read_text(encoding="utf-8"), cat), encoding="utf-8", newline="\n")
        cli(["workspace", "mkdirs", ws_dir], args.profile)
        cli(["workspace", "import-dir", tmp, ws_dir, "--overwrite"], args.profile)
    print(f"Hochgeladen nach {ws_dir} (Katalog {cat})")

    # 2. Testkatalog vorbereiten
    if args.reset:
        sql(f"DROP CATALOG IF EXISTS {cat} CASCADE", args.profile)
        sql(f"DROP CATALOG IF EXISTS {cat}_hr CASCADE", args.profile)
    sql(f"CREATE CATALOG IF NOT EXISTS {cat}", args.profile)
    sql(f"CREATE SCHEMA IF NOT EXISTS {cat}.school_dlt_db", args.profile)

    warehouse_id = cli_json(["warehouses", "list"], args.profile)[0]["id"]

    tasks = []

    def add(key, spec):
        task = {"task_key": key, **spec}
        if tasks:
            # Buchreihenfolge einhalten, aber nach einem Fehler weitertesten
            task["depends_on"] = [{"task_key": tasks[-1]["task_key"]}]
            task["run_if"] = "ALL_DONE"
        tasks.append(task)

    def nb_task(path):
        return {"notebook_task": {"notebook_path": f"{ws_dir}/{path}"}}

    if args.clean:
        add("clean", {"notebook_task": {"notebook_path": f"{ws_dir}/Includes/School-Setup-FreeEdition",
                                        "base_parameters": {"clean": "1"}}})

    def in_chapters(path):
        return any(path.startswith(f"Chapter {c} ") for c in args.chapters)

    notebooks = [n for n in NOTEBOOKS
                 if (not args.only or any(o in n for o in args.only))
                 and (not args.chapters or in_chapters(n))]
    for i, nb in enumerate(notebooks):
        add(f"nb{i:02d}", nb_task(nb))

    if not args.only and (not args.chapters or "6" in args.chapters):
        # 3. Test-Pipeline anlegen oder aktualisieren
        name = f"{cat}_school_pipeline"
        spec = {
            "name": name,
            "catalog": cat,
            "schema": "school_dlt_db",
            "serverless": True,
            "development": True,
            "libraries": [{"notebook": {"path": f"{ws_dir}/{p}"}} for p in PIPELINE_SOURCES],
        }
        existing = [p for p in cli_json(["pipelines", "list-pipelines"], args.profile) if p.get("name") == name]
        if existing:
            pipeline_id = existing[0]["pipeline_id"]
            cli(["pipelines", "update", pipeline_id, "--json", json.dumps(spec)], args.profile)
        else:
            pipeline_id = cli_json(["pipelines", "create", "--json", json.dumps(spec)], args.profile)["pipeline_id"]
        print(f"Pipeline {name}: {pipeline_id}")
        add("pipeline", {"pipeline_task": {"pipeline_id": pipeline_id, "full_refresh": True}})
        for i, nb in enumerate(AFTER_PIPELINE_NOTEBOOKS):
            add(f"after{i:02d}", nb_task(nb))
        for i, f in enumerate(SQL_FILES if not args.chapters else []):
            add(f"sql{i:02d}", {"sql_task": {"file": {"path": f"{ws_dir}/{f}", "source": "WORKSPACE"},
                                             "warehouse_id": warehouse_id}})

    # 4. Einmaligen Job starten und abwarten
    run = cli_json(["jobs", "submit", "--no-wait", "--json",
                    json.dumps({"run_name": f"{cat}-free-edition-test", "tasks": tasks})], args.profile)
    run_id = run["run_id"]
    print(f"Run {run_id} gestartet")
    while True:
        r = cli_json(["jobs", "get-run", str(run_id)], args.profile)
        if r["state"]["life_cycle_state"] in {"TERMINATED", "INTERNAL_ERROR", "SKIPPED"}:
            break
        time.sleep(20)
    print(f"Run: {r['state'].get('result_state')}  {r.get('run_page_url')}")

    labels = {t["task_key"]: t for t in tasks}
    for t in sorted(r["tasks"], key=lambda t: t.get("start_time", 0) or 0):
        st = t["state"].get("result_state") or t["state"]["life_cycle_state"]
        spec = labels[t["task_key"]]
        label = (spec.get("notebook_task", {}).get("notebook_path")
                 or spec.get("sql_task", {}).get("file", {}).get("path")
                 or "Pipeline 6.1 + 6.4").replace(ws_dir + "/", "")
        print(f"{st:10s} {label}")
        if st not in {"SUCCESS", "UPSTREAM_FAILED", "UPSTREAM_CANCELED"}:
            out = cli_json(["jobs", "get-run-output", str(t["run_id"])], args.profile)
            msg = out.get("error") or t["state"].get("state_message", "")
            print("           " + " ".join(str(msg).split())[:600])


if __name__ == "__main__":
    main()
