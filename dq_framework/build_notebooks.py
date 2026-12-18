# Regenerates the Fabric notebooks from their .py sources, and the AdventureWorks seed SQL from aw_rules.py. Run: python build_notebooks.py
import json, sys
import os
root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "src", "notebooks") + os.sep
meta = {"kernel_info": {"name": "synapse_pyspark"},
        "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark", "language": "Python"},
        "language_info": {"name": "python"}}
def md(t): return {"cell_type": "markdown", "metadata": {}, "source": t.splitlines(True)}
def code(t, tags=None):
    m = {"tags": tags} if tags else {}
    return {"cell_type": "code", "metadata": m, "execution_count": None, "outputs": [], "source": t.strip("\n").splitlines(True)}
def save(name, cells):
    json.dump({"nbformat": 4, "nbformat_minor": 5, "metadata": meta, "cells": cells}, open(root + name, "w"), indent=1)

engine = open(root + "dq_engine.py").read()
save("nb_dq_engine.ipynb", [
    md("# nb_dq_engine\n\nData quality rule engine for Bronze to Silver loads. Rules and logs live in the `sql_data_quality` database.\n\n"
       "Do not run this notebook on its own. Load it into your load notebook with `%run nb_dq_engine`, then call `run_quality_checks(...)`.\n\n"
       "Source of truth: `src/notebooks/dq_engine.py`. This notebook is generated from it."),
    code(engine),
])

save("nb_dq_load_example.ipynb", [
    md("# nb_dq_load_example\n\nExample Bronze to Silver load with data quality checks.\n\n"
       "1. Attach the **Silver** lakehouse as the default lakehouse. Quarantined rows go to the separate **lh_ops** lakehouse, so create it first.\n"
       "2. Fill in the parameters. In a pipeline, pass them from the Notebook activity.\n"
       "3. Register the Silver table and its rules in `sql_data_quality` first (`dq.sp_UpsertEntity`, `dq.sp_UpsertRule`)."),
    code('''
# Parameters
dq_sql_server = "<your-server>.database.fabric.microsoft.com"   # sql_data_quality > Settings > Connection strings
dq_sql_database = "sql_data_quality-<guid>"                     # full database name from the connection string

workspace_name = "<workspace>"        # as registered in dq.Entity
silver_lakehouse = "lh_silver"        # as registered in dq.Entity
schema_name = "dbo"
table_name = "Customer"

bronze_table = "lh_bronze.Customer"   # source; any table or path Spark can read
silver_table = "Customer"             # target in the default (Silver) lakehouse
pipeline_run_id = None                # pass @pipeline().RunId from a pipeline

ops_lakehouse = "lh_ops"              # quarantined rows land here, as quarantine_<schema>_<table>
ops_tables_path = None                # only if lh_ops is in another workspace:
                                      # "abfss://<workspace>@onelake.dfs.fabric.microsoft.com/lh_ops.Lakehouse/Tables"
''', tags=["parameters"]),
    code("%run nb_dq_engine"),
    code('''
bronze_df = spark.read.table(bronze_table)

store = SqlMetadataStore(server=dq_sql_server, database=dq_sql_database)

# Raises DataQualityStopError if a Stop rule fails; nothing below runs and Silver is untouched.
result = run_quality_checks(
    df=bronze_df,
    store=store,
    workspace_name=workspace_name,
    lakehouse_name=silver_lakehouse,
    schema_name=schema_name,
    table_name=table_name,
    pipeline_run_id=pipeline_run_id,
    quarantine_lakehouse=ops_lakehouse,
    quarantine_path=ops_tables_path,
)
print(result.summary())
'''),
    code('''
# Write only the rows that passed. Replace with your own merge/upsert logic.
result.clean_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_table)
'''),
    code('''
# Return a short status to the pipeline.
import json
notebookutils.notebook.exit(json.dumps({
    "dq_run_id": result.run_id,
    "dq_status": result.status,
    "rows_read": result.rows_read,
    "rows_passed": result.rows_passed,
    "rows_quarantined": result.rows_quarantined,
    "quarantine_table": result.quarantine_table,
}))
'''),
])
print("ok")


# --------------------------------------------------------------------------------------
# AdventureWorks sample: seed SQL, setup notebook, end-to-end test notebook
# --------------------------------------------------------------------------------------
sample_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "samples", "adventureworks") + os.sep
sys.path.insert(0, sample_dir)
import aw_rules  # noqa: E402


def sql_str(v):
    return "NULL" if v is None else "N'" + str(v).replace("'", "''") + "'"


lines = [
    "/*",
    "  Seed data quality rules for the AdventureWorksLT sample. Generated from samples/adventureworks/aw_rules.py.",
    "  Run in the sql_data_quality database after deploying it. Safe to re-run.",
    "  Set @WorkspaceName to the workspace that holds lh_silver.",
    "*/",
    "SET NOCOUNT ON;",
    "DECLARE @WorkspaceName NVARCHAR(200) = N'<your-workspace>';",
    "DECLARE @EntityId INT;",
    "DECLARE @Ids TABLE (Id INT);",
    "",
]
for ent in aw_rules.ENTITIES:
    lines += [
        f"-- {ent['table']}",
        "DELETE FROM @Ids;",
        "INSERT INTO @Ids EXEC dq.sp_UpsertEntity @WorkspaceName = @WorkspaceName, "
        f"@LakehouseName = {sql_str(aw_rules.SILVER_LAKEHOUSE)}, @SchemaName = {sql_str(aw_rules.SCHEMA)}, "
        f"@TableName = {sql_str(ent['table'])}, @KeyColumns = {sql_str(ent['key_columns'])}, @Description = {sql_str(ent['description'])};",
        "SELECT @EntityId = Id FROM @Ids;",
    ]
    for name, rtype, cols, params, action, desc in ent["rules"]:
        lines.append(
            "INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, "
            f"@RuleName = {sql_str(name)}, @RuleTypeCode = '{rtype}', @Columns = {sql_str(cols)}, "
            f"@Parameters = {sql_str(None if params is None else json.dumps(params))}, @Action = '{action}', @Description = {sql_str(desc)};"
        )
    lines.append("")
lines += [
    "SELECT e.TableName, r.RuleName, r.RuleTypeCode, r.Action",
    "FROM dq.Rule r JOIN dq.Entity e ON e.EntityId = r.EntityId",
    f"WHERE e.LakehouseName = {sql_str(aw_rules.SILVER_LAKEHOUSE)} AND e.TableName LIKE N'saleslt[_]%'",
    "ORDER BY e.TableName, r.RuleId;",
]
open(sample_dir + "seed_adventureworks_rules.sql", "w").write("\n".join(lines) + "\n")

issues_src = open(sample_dir + "aw_issues.py").read()
rules_src = open(sample_dir + "aw_rules.py").read()


def save_to(path, cells):
    json.dump({"nbformat": 4, "nbformat_minor": 5, "metadata": meta, "cells": cells}, open(path, "w"), indent=1)


save_to(sample_dir + "nb_dq_setup_adventureworks.ipynb", [
    md("# nb_dq_setup_adventureworks\n\n"
       "Loads four AdventureWorksLT tables into **lh_bronze** and plants known data quality issues, "
       "so the end-to-end test can show Stop, Quarantine and Warn.\n\n"
       "Before running:\n"
       "1. Create a new Fabric SQL database `sql_adventureworks` and choose **Sample data** on its home page "
       "(only offered on a brand-new database). This loads the `SalesLT` schema.\n"
       "2. Attach **lh_bronze** as this notebook's default lakehouse.\n"
       "3. Fill in the parameters below."),
    code('''
# Parameters
aw_sql_server = "<your-server>.database.fabric.microsoft.com"   # sql_adventureworks > Settings > Connection strings
aw_sql_database = "sql_adventureworks-<guid>"                   # full database name from the connection string
plant_issues = True                                             # False loads clean data
''', tags=["parameters"]),
    md("## Issue definitions\nSame code as `samples/adventureworks/aw_issues.py`."),
    code(issues_src),
    code('''
try:
    import notebookutils
    token = notebookutils.credentials.getToken("https://database.windows.net/")
except ImportError:
    from notebookutils import mssparkutils
    token = mssparkutils.credentials.getToken("https://database.windows.net/")

jdbc_url = (f"jdbc:sqlserver://{aw_sql_server}:1433;database={aw_sql_database};"
            "encrypt=true;trustServerCertificate=false;loginTimeout=30")

for bronze_table, (source_table, drop_cols) in SOURCES.items():
    df = (spark.read.format("jdbc")
          .option("url", jdbc_url)
          .option("dbtable", source_table)
          .option("accessToken", token)
          .load()
          .drop(*drop_cols))
    clean_count = df.count()
    if plant_issues:
        df = PLANTERS[bronze_table](df)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(bronze_table)
    print(f"{source_table} -> lh_bronze.{bronze_table}: {clean_count} source rows, {df.count()} written")
'''),
])

save_to(sample_dir + "nb_dq_test_end_to_end.ipynb", [
    md("# nb_dq_test_end_to_end\n\n"
       "Runs the four AdventureWorks tables from **lh_bronze** to **lh_silver** through the DQ engine and checks "
       "that each rule action behaves as expected:\n\n"
       "| Table | Expected |\n|---|---|\n"
       "| saleslt_customer | Warning: 5 rows quarantined, title and freshness warnings |\n"
       "| saleslt_product | Warning: 1 row quarantined, sell date warning |\n"
       "| saleslt_salesorderheader | Failed: Stop rule on order status, nothing written to Silver |\n"
       "| saleslt_salesorderdetail | Warning: 3 rows quarantined, discount warning |\n\n"
       "Before running:\n"
       "1. Deploy `sql_data_quality` and run `seed_adventureworks_rules.sql` in it.\n"
       "2. Run `nb_dq_setup_adventureworks`.\n"
       "3. Create the lakehouse `lh_ops`, and attach **lh_silver** as this notebook's default lakehouse. "
       "All three lakehouses must be in this workspace.\n"
       "4. Fill in the parameters below."),
    code('''
# Parameters
dq_sql_server = "<your-server>.database.fabric.microsoft.com"   # sql_data_quality > Settings > Connection strings
dq_sql_database = "sql_data_quality-<guid>"
workspace_name = "<your-workspace>"                             # same value as in seed_adventureworks_rules.sql
bronze_lakehouse = "lh_bronze"
ops_lakehouse = "lh_ops"
reset_quarantine = True                                         # drop old quarantine tables first, so counts are exact
''', tags=["parameters"]),
    code("%run nb_dq_engine"),
    md("## Expected results\nSame as `samples/adventureworks/aw_rules.py`."),
    code(rules_src),
    code('''
store = SqlMetadataStore(server=dq_sql_server, database=dq_sql_database)
results = {}

for ent in ENTITIES:
    table = ent["table"]
    if reset_quarantine:
        spark.sql(f"DROP TABLE IF EXISTS {ops_lakehouse}.quarantine_{SCHEMA}_{table}")
    bronze_df = spark.read.table(f"{bronze_lakehouse}.{table}")
    try:
        r = run_quality_checks(bronze_df, store, workspace_name, SILVER_LAKEHOUSE, table, schema_name=SCHEMA,
                               quarantine_lakehouse=ops_lakehouse)
        r.clean_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
        results[table] = {"status": r.status, "run_id": r.run_id, "rows_quarantined": r.rows_quarantined,
                          "warn_failed": [o.rule_name for o in r.outcomes if o.action == "Warn" and o.status == "Failed"]}
        print(r.summary(), "\\n")
    except DataQualityStopError as e:
        results[table] = {"status": "Failed", "run_id": e.run_id, "error": str(e)}
        print(f"{table}: STOPPED (run {e.run_id}): {e}\\n")
'''),
    code('''
# Check the results against the expectations.
problems = []
for table, exp in EXPECTED.items():
    got = results[table]
    if got["status"] != exp["status"]:
        problems.append(f"{table}: status {got['status']}, expected {exp['status']}")
    if "min_quarantined" in exp and got.get("rows_quarantined", 0) < exp["min_quarantined"]:
        problems.append(f"{table}: {got.get('rows_quarantined')} rows quarantined, expected at least {exp['min_quarantined']}")
    for rule in exp.get("warn_rules", []):
        if rule not in got.get("warn_failed", []):
            problems.append(f"{table}: expected warning '{rule}' was not raised")
    for rule in exp.get("stop_rules", []):
        if rule not in got.get("error", ""):
            problems.append(f"{table}: expected Stop rule '{rule}' did not stop the load")

if problems:
    raise AssertionError("End-to-end test failed:\\n" + "\\n".join(problems))
print("End-to-end test passed: Stop, Quarantine and Warn all behaved as expected.")
'''),
    md("## Look at the logs and quarantine tables"),
    code('''
run_ids = ",".join(str(v["run_id"]) for v in results.values() if v.get("run_id"))
display(spark.createDataFrame(store._exec(f"""
    SELECT r.RunId, e.TableName, r.Status, r.RowsRead, r.RowsPassed, r.RowsQuarantined, r.ErrorMessage
    FROM dq.Run r JOIN dq.Entity e ON e.EntityId = r.EntityId
    WHERE r.RunId IN ({run_ids}) ORDER BY r.RunId""")))
'''),
    code('''
display(spark.createDataFrame(store._exec(f"""
    SELECT w.RunId, e.TableName, ru.RuleName, w.RowsFailed, w.SampleKeys, w.Message
    FROM dq.Warning w JOIN dq.Rule ru ON ru.RuleId = w.RuleId JOIN dq.Entity e ON e.EntityId = ru.EntityId
    WHERE w.RunId IN ({run_ids}) ORDER BY w.RunId""")))
'''),
    code('''
for ent in ENTITIES:
    name = f"{ops_lakehouse}.quarantine_{SCHEMA}_{ent['table']}"
    if spark.catalog.tableExists(name):
        print(name)
        display(spark.read.table(name).select(ent["key_columns"], "_dq_failed_rules", "_dq_run_id", "_dq_quarantined_at"))
'''),
])
print("samples ok")
