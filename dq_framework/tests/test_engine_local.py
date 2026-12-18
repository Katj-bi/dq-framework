# Local test of the DQ rule engine with an in-memory metadata store. Needs Java 17+ and: pip install pyspark
# Run: python tests/test_engine_local.py
import sys, json, datetime as dt
import os; sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "notebooks"))
from pyspark.sql import SparkSession
import dq_engine as E

spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
written = {}
E._write_quarantine = lambda d, t: written.setdefault(t, []).append(d.collect())

class FakeStore:
    def __init__(s, rules): s.rules=rules; s.runs={}; s.results=[]; s.n=0
    def get_entity(s,*a): return {"EntityId":1,"KeyColumns":"id"}
    def get_active_rules(s,eid): return s.rules
    def start_run(s,eid,p,rr): s.n+=1; s.runs[s.n]={"rows_read":rr}; return s.n
    def log_rule_result(s,run_id,rule_id,status,*a): s.results.append((rule_id,status,a))
    def end_run(s,run_id,status,**k): s.runs[run_id].update(status=status,**k)

now = dt.datetime.now()
rows = [(1,"A",10.0,now,1),(2,"B",50.0,now,2),(3,None,200.0,now,1),(3,"Z",-1.0,now,0),(5,"A",None,now,3)]
df = spark.createDataFrame(rows, "id int, code string, amount double, ts timestamp, qty int")

def R(i,t,scope,action,cols=None,p=None): return {"RuleId":i,"RuleName":f"r{i}_{t}","RuleTypeCode":t,"Scope":scope,"Columns":cols,"Parameters":json.dumps(p) if p else None,"Action":action}

# Test 1: quarantine + warn, no stop
rules=[R(1,"row_count","Table","Warn",p={"min":1,"max":3}),
       R(2,"freshness","Table","Stop","ts",{"max_age_hours":1}),
       R(3,"not_null","Row","Quarantine","code"),
       R(4,"unique","Row","Quarantine","id"),
       R(5,"allowed_values","Row","Warn","code",{"values":["A","B"]}),
       R(6,"range","Row","Warn","amount",{"min":0,"max":100}),
       R(7,"custom_sql","Row","Quarantine",None,{"expression":"qty > 0"})]
st=FakeStore(rules)
res=E.run_quality_checks(df,st,"w","l","t")
print(res.summary())
assert res.rows_read==5 and res.status=="Warning"
# quarantine: id3 x2 (unique; one also null code, other qty 0) -> 2 rows; id others qty>0. So quarantined 2
assert res.rows_quarantined==2, res.rows_quarantined
assert sorted(r.id for r in res.clean_df.collect())==[1,2,5]
assert "__dq" not in str(res.clean_df.columns)
q=written["lh_ops.quarantine_dbo_t"][0]; print([ (r.id, r._dq_failed_rule_ids) for r in q])
ws=[r for r in st.results if r[0]==5][0]; print("warn sample", ws)
assert st.runs[1]["status"]=="Warning"

# Test 2: stop rule fails
st=FakeStore([R(1,"row_count","Table","Stop",p={"min":10})])
try: E.run_quality_checks(df,st,"w","l","t"); assert False
except E.DataQualityStopError as e: print("STOP OK:", e)
assert st.runs[1]["status"]=="Failed"

# Test 3: bad rule -> error -> stop
st=FakeStore([R(1,"custom_sql","Row","Warn",None,{"expression":"nope_col > 1"}), R(2,"not_null","Row","Warn","missing")])
try: E.run_quality_checks(df,st,"w","l","t"); assert False
except E.DataQualityStopError as e: print("ERROR OK:", str(e)[:120])
print([r[1] for r in st.results])

# Test 4: all pass
st=FakeStore([R(1,"not_null","Row","Quarantine","id"),R(2,"range","Row","Stop","id",{"min":1,"inclusive":True})])
res=E.run_quality_checks(df,st,"w","l","t"); assert res.status=="Succeeded" and res.rows_passed==5
# Test 5: no rules
res=E.run_quality_checks(df,FakeStore([]),"w","l","t"); assert res.status=="Succeeded"
# Test 6: stale freshness warn
old=spark.createDataFrame([(1,dt.datetime(2020,1,1))],"id int, ts timestamp")
res=E.run_quality_checks(old,FakeStore([R(1,"freshness","Table","Warn","ts",{"max_age_hours":24})]),"w","l","t")
print(res.summary()); assert res.status=="Warning"
print("ALL TESTS PASSED")

# Test 7: quarantine to an abfss path (Ops lakehouse in another workspace)
res = E.run_quality_checks(df, FakeStore([R(3, "not_null", "Row", "Quarantine", "code")]), "w", "l", "t",
                           quarantine_path="abfss://ws@onelake.dfs.fabric.microsoft.com/lh_ops.Lakehouse/Tables/")
assert res.quarantine_table == "abfss://ws@onelake.dfs.fabric.microsoft.com/lh_ops.Lakehouse/Tables/quarantine_dbo_t", res.quarantine_table
assert res.quarantine_table in written
print("PATH TEST PASSED")
