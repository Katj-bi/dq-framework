# DQ Framework

A small, metadata-driven data quality framework for Microsoft Fabric. It checks data on its way from Bronze to Silver lakehouse tables. It is separate from the FMD framework and has no dependency on it.

## How it works

1. Rules for each Silver table live in a separate Fabric SQL database, `sql_data_quality`.
2. A PySpark notebook (`nb_dq_engine`) reads the Bronze data, fetches the rules, checks them and returns only the passing rows for your Silver load.
3. Each rule has one action:
   - **Stop**: the whole load fails and nothing is written to Silver.
   - **Quarantine**: failing rows are left out of Silver and written to a quarantine Delta table in a separate Ops lakehouse (`lh_ops`).
   - **Warn**: all rows continue; the failure is logged in `dq.Warning`.
4. Every run and rule result is logged in the database.

## Database objects (`dq` schema)

| Object | Purpose |
| --- | --- |
| `dq.RuleType` | Supported rule types, with their scope (Row or Table). Seeded after deployment. |
| `dq.Entity` | Silver tables to check: workspace, lakehouse, schema, table, key columns. |
| `dq.Rule` | One row per rule: type, column(s), JSON parameters, action. |
| `dq.Run` | One row per Bronze to Silver load: status and row counts. |
| `dq.RuleResult` | One row per rule evaluated in a run. |
| `dq.Warning` | Failed Warn rules, with sample keys of failing rows. |
| `sp_UpsertEntity`, `sp_UpsertRule` | Register tables and rules (with validation). |
| `sp_GetEntity`, `sp_GetActiveRules` | Used by the engine to fetch metadata. |
| `sp_StartRun`, `sp_LogRuleResult`, `sp_EndRun` | Used by the engine to log a run. |

## Rule types

| Type | Scope | Columns | Parameters |
| --- | --- | --- | --- |
| `not_null` | Row | required | none |
| `unique` | Row | required, comma-separated for a combined key | none |
| `allowed_values` | Row | required | `{"values": ["A", "B"]}` |
| `range` | Row | required | `{"min": 0, "max": 100, "inclusive": true}` (either bound optional) |
| `custom_sql` | Row | optional | `{"expression": "OrderQty > 0"}`: a Spark SQL condition that must be true |
| `row_count` | Table | none | `{"min": 1, "max": 1000000}` |
| `freshness` | Table | timestamp column | `{"max_age_hours": 24}` |

Table-level rules can only use Stop or Warn. NULL values pass `allowed_values` and `range`; add a `not_null` rule if NULL should fail.

## Deploy the database

1. In your Fabric workspace, choose **New item > SQL database** and name it `sql_data_quality`.
2. Deploy the schema in one of these ways:
   - **Quick start:** open the database's query editor and run `deploy/sql_data_quality_deploy_all.sql` once on the empty database.
   - **Source-controlled:** open `src/sql_data_quality` in VS Code with the SQL Database Projects extension, build it, and publish to the Fabric SQL database. Use this for later changes.
3. Check that `SELECT * FROM dq.RuleType` returns 7 rows.

## Example: register a table and a rule

```sql
DECLARE @t TABLE (EntityId INT);
INSERT @t EXEC dq.sp_UpsertEntity
     @WorkspaceName = 'MyWorkspace', @LakehouseName = 'lh_silver',
     @SchemaName = 'dbo', @TableName = 'Customer', @KeyColumns = 'CustomerID';
DECLARE @EntityId INT = (SELECT EntityId FROM @t);

EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = 'CustomerID not null',
     @RuleTypeCode = 'not_null', @Columns = 'CustomerID', @Action = 'Quarantine';
```

## Use the rule engine in a load notebook

1. Import `src/notebooks/nb_dq_engine.ipynb` and `nb_dq_load_example.ipynb` into your Fabric workspace (**Import > Notebook**).
2. Create a lakehouse called `lh_ops` for quarantined rows. Keeping it apart means nothing in Silver is ever bad data.
3. In your load notebook, attach the Silver lakehouse as the default lakehouse, then:

```python
%run nb_dq_engine

store = SqlMetadataStore(server="<server>.database.fabric.microsoft.com", database="sql_data_quality-<guid>")
result = run_quality_checks(
    df=spark.read.table("lh_bronze.Customer"),
    store=store,
    workspace_name="<workspace>", lakehouse_name="lh_silver",
    schema_name="dbo", table_name="Customer",
    pipeline_run_id=None,            # pass @pipeline().RunId from a pipeline
    quarantine_lakehouse="lh_ops",   # default
)
print(result.summary())
result.clean_df.write.mode("overwrite").saveAsTable("Customer")
```

The server and full database name are under the SQL database's **Settings > Connection strings**. The engine signs in with the identity running the notebook, so that identity needs read and execute rights on the `dq` schema.

### What the engine does

1. Looks up the entity in `dq.Entity` and its active rules. An unregistered table raises an error.
2. Counts the Bronze rows and opens a row in `dq.Run`.
3. Checks table rules (`row_count`, `freshness`).
4. Checks all row rules in one pass over the data.
5. If any **Stop** rule failed, or any rule could not be evaluated (wrong column name, invalid expression), it logs the results, marks the run Failed and raises `DataQualityStopError`. Your notebook stops before writing to Silver, and a pipeline sees the activity fail.
6. Rows failing any **Quarantine** rule are appended to `lh_ops.quarantine_<schema>_<table>` (for example `quarantine_dbo_Customer`), with `_dq_run_id`, `_dq_failed_rule_ids`, `_dq_failed_rules` and `_dq_quarantined_at`. They are left out of `result.clean_df`.
7. **Warn** failures are logged in `dq.Warning`, with up to 10 key values of failing rows taken from `dq.Entity.KeyColumns`.
8. Every rule result is logged in `dq.RuleResult`, and the run is closed as Succeeded, or as Warning if anything failed without stopping.

`result` has `run_id`, `status`, `clean_df`, `rows_read`, `rows_passed`, `rows_quarantined`, `quarantine_table` and `outcomes`. Quarantine options:
- `quarantine_lakehouse`: Ops lakehouse in the same workspace as the notebook. Default `lh_ops`.
- `quarantine_table`: table name. Default `quarantine_<schema>_<table>`.
- `quarantine_path`: if `lh_ops` is in another workspace, its OneLake `Tables` path, for example `abfss://<workspace>@onelake.dfs.fabric.microsoft.com/lh_ops.Lakehouse/Tables`. This overrides `quarantine_lakehouse`.

Notes:
- `unique` fails every copy of a duplicated key, not just the extra ones.
- `custom_sql` is a Spark SQL condition on the row, for example `OrderQty > 0 AND UnitPrice >= 0`. If it returns NULL, the row fails.

## Run the AdventureWorks example

This loads four AdventureWorksLT tables into Bronze with some bad rows planted on purpose, and runs them through the engine to Silver.

1. **Lakehouses:** create `lh_bronze`, `lh_silver` and `lh_ops` in one workspace.
2. **Source data:** create a new Fabric SQL database `sql_adventureworks` and choose **Sample data** on its home page. This loads the `SalesLT` schema. Fabric only offers this on a brand-new database, which is why it is kept apart from `sql_data_quality`.
3. **DQ database:** deploy `sql_data_quality` (see above), then set `@WorkspaceName` in `samples/adventureworks/seed_adventureworks_rules.sql` and run it. This registers four Silver tables and 17 rules.
4. **Bronze:** import and run `nb_dq_setup_adventureworks` with `lh_bronze` as the default lakehouse. It copies the tables over JDBC and plants the issues below.
5. **Test:** import `nb_dq_engine` and `nb_dq_test_end_to_end`, attach `lh_silver` as the default lakehouse, fill in the parameters and run. The notebook fails if any result is not as expected, then shows the run log, warnings and quarantined rows.

| Bronze table | Planted issues | Expected result |
| --- | --- | --- |
| `saleslt_customer` | 2 missing emails, 1 invalid email, 1 unknown title, 1 duplicate customer | Warning: 5 rows in `lh_ops.quarantine_dbo_saleslt_customer`; title and freshness warnings |
| `saleslt_product` | 1 negative list price, 1 sell end date before start | Warning: 1 row quarantined; sell date warning |
| `saleslt_salesorderheader` | 1 order with status 9 | Failed: Stop rule, nothing written to Silver |
| `saleslt_salesorderdetail` | 1 zero quantity, 1 discount of 1.5, 1 duplicate line | Warning: 3 rows quarantined; discount warning |

The freshness warning is expected, because the sample data is from 2008. Set `plant_issues = False` in the setup notebook to load clean data.

## Folder layout

```
DQ_FRAMEWORK/
  README.md
  deploy/sql_data_quality_deploy_all.sql   single script for a first deployment
  src/sql_data_quality/                    SQL database project (source of truth)
    Security/  dq/Tables/  dq/StoredProcedures/  scripts/PostDeployment.sql
  src/notebooks/
    dq_engine.py                           rule engine source (source of truth)
    nb_dq_engine.ipynb                     generated from dq_engine.py, import into Fabric
    nb_dq_load_example.ipynb               example Bronze to Silver load
  samples/adventureworks/
    aw_rules.py                            sample rules and expected results (source of truth)
    aw_issues.py                           planted data quality issues
    seed_adventureworks_rules.sql          generated from aw_rules.py, run in sql_data_quality
    nb_dq_setup_adventureworks.ipynb       loads SalesLT into lh_bronze
    nb_dq_test_end_to_end.ipynb            Bronze to Silver test of Stop, Quarantine and Warn
  tests/test_engine_local.py               local Spark test of the engine with an in-memory metadata store
  tests/test_adventureworks_local.py       local Spark test of the sample rules on synthetic SalesLT data
  build_notebooks.py                       regenerates the notebooks and the seed SQL
```

## Status

- Step 1, database: scripts written. Not yet deployed to or tested against a live Fabric SQL database.
- Step 2, rule engine: written. Tested locally on Spark 4.0 with an in-memory metadata store (all seven rule types and all three actions). Not yet run in Fabric (Spark 3.5) or against the real database.
- Step 3, AdventureWorks sample and end-to-end test: written. The sample rules and planted issues were tested locally on synthetic SalesLT-shaped data, and every table gave its expected result. The real run in Fabric is the first test against the live database and the real sample data.
