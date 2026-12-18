# Local test of the AdventureWorks sample: synthetic SalesLT-shaped data, the planted issues
# and the sample rules, run through the engine with an in-memory metadata store.
# Needs Java 17+ and: pip install pyspark.  Run: python tests/test_adventureworks_local.py
import datetime as dt, decimal as D, json, os, sys
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "src", "notebooks"))
sys.path.insert(0, os.path.join(here, "..", "samples", "adventureworks"))
from pyspark.sql import SparkSession
import dq_engine as E, aw_issues, aw_rules

spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
written = {}
E._write_quarantine = lambda d, t: written.setdefault(t, []).extend(d.collect())

old = dt.datetime(2008, 6, 1)
titles = ["Mr.", "Ms.", "Sr.", "Sra.", None]
data = {
 "saleslt_customer": spark.createDataFrame(
    [(i, titles[i % 5], f"First{i}", f"Last{i}", f"user{i}@adventure-works.com", old) for i in range(1, 151)],
    "CustomerID int, Title string, FirstName string, LastName string, EmailAddress string, ModifiedDate timestamp"),
 "saleslt_product": spark.createDataFrame(
    [(700 + i, f"Product {i}", f"PN-{i:04d}", D.Decimal("10.0000") * i, old, None if i % 2 else old + dt.timedelta(days=400), old) for i in range(1, 51)],
    "ProductID int, Name string, ProductNumber string, ListPrice decimal(19,4), SellStartDate timestamp, SellEndDate timestamp, ModifiedDate timestamp"),
 "saleslt_salesorderheader": spark.createDataFrame(
    [(71770 + i, 5, 100 + i, old) for i in range(1, 33)],
    "SalesOrderID int, Status tinyint, CustomerID int, ModifiedDate timestamp"),
 "saleslt_salesorderdetail": spark.createDataFrame(
    [(71771, 110000 + i, 1 + i % 3, 700 + i % 50, D.Decimal("5.0000"), D.Decimal("0.0000"), old) for i in range(1, 101)],
    "SalesOrderID int, SalesOrderDetailID int, OrderQty smallint, ProductID int, UnitPrice decimal(19,4), UnitPriceDiscount decimal(19,4), ModifiedDate timestamp"),
}

class Store:
    def __init__(s, ent):
        s.rules = [{"RuleId": i + 1, "RuleName": n, "RuleTypeCode": t, "Scope": "Table" if t in ("row_count", "freshness") else "Row",
                    "Columns": c, "Parameters": None if p is None else json.dumps(p), "Action": a}
                   for i, (n, t, c, p, a, _) in enumerate(ent["rules"])]
        s.rules.sort(key=lambda r: 0 if r["Scope"] == "Table" else 1)
        s.ent = ent; s.end = None
    def get_entity(s, *a): return {"EntityId": 1, "KeyColumns": s.ent["key_columns"]}
    def get_active_rules(s, _): return s.rules
    def start_run(s, *a): return 1
    def log_rule_result(s, *a): pass
    def end_run(s, run_id, status, **k): s.end = status

problems = []
for ent in aw_rules.ENTITIES:
    t = ent["table"]
    clean = data[t]
    # Clean data must pass every row rule (only the freshness warning is expected on old sample data).
    r0 = E.run_quality_checks(clean, Store(ent), "w", "lh_silver", t, quarantine_lakehouse="lh_ops")
    unexpected = [o.rule_name for o in r0.outcomes if o.status != "Passed" and o.rule_type != "freshness"]
    if unexpected or r0.rows_quarantined:
        problems.append(f"{t}: clean data failed {unexpected}")
    planted = aw_issues.PLANTERS[t](clean)
    exp = aw_rules.EXPECTED[t]
    try:
        r = E.run_quality_checks(planted, Store(ent), "w", "lh_silver", t, quarantine_lakehouse="lh_ops")
        warns = [o.rule_name for o in r.outcomes if o.action == "Warn" and o.status == "Failed"]
        print(r.summary())
        got = {"status": r.status, "q": r.rows_quarantined, "warns": warns}
        if r.status != exp["status"]: problems.append(f"{t}: status {r.status}")
        if r.rows_quarantined != exp.get("min_quarantined", 0): problems.append(f"{t}: quarantined {r.rows_quarantined}")
        if sorted(warns) != sorted(exp.get("warn_rules", [])): problems.append(f"{t}: warns {warns}")
        if r.clean_df.count() != planted.count() - r.rows_quarantined: problems.append(f"{t}: clean count")
    except E.DataQualityStopError as e:
        print(f"{t}: STOPPED: {e}")
        if exp["status"] != "Failed" or not all(s in str(e) for s in exp.get("stop_rules", [])):
            problems.append(f"{t}: unexpected stop {e}")
print("quarantine targets:", sorted(written))
assert not problems, problems
print("ADVENTUREWORKS TEST PASSED")
