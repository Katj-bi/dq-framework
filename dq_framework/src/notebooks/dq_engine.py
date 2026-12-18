"""
DQ Framework - rule engine.

Checks a Bronze DataFrame against the rules stored in the sql_data_quality database
before it is written to Silver.

    result = run_quality_checks(
        df=bronze_df,
        store=SqlMetadataStore(server="<server>", database="<database>"),
        workspace_name="MyWorkspace",
        lakehouse_name="lh_silver",
        schema_name="dbo",
        table_name="Customer",
    )
    result.clean_df.write.mode("overwrite").saveAsTable("dbo.Customer")
    # Quarantined rows are in lh_ops.quarantine_dbo_Customer.

Rule actions:
    Stop        A failing rule fails the whole load: DataQualityStopError is raised and
                nothing should be written to Silver.
    Quarantine  Failing rows are appended to a quarantine Delta table in the Ops lakehouse
                (lh_ops) and left out of result.clean_df.
    Warn        All rows continue. The failure is logged in dq.Warning.

A rule that cannot be evaluated (bad column name, invalid expression) is logged with
status Error and fails the load, because the data has not really been checked.
"""

from __future__ import annotations

import json
import struct
from dataclasses import dataclass, field
from typing import Any, Optional

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

VALID_ACTIONS = ("Stop", "Quarantine", "Warn")
MAX_SAMPLE_KEYS = 10
FAIL_COL_PREFIX = "__dq_fail_"


class DataQualityStopError(Exception):
    """Raised when a Stop rule fails or a rule cannot be evaluated."""

    def __init__(self, message: str, run_id: Optional[int] = None):
        super().__init__(message)
        self.run_id = run_id


# --------------------------------------------------------------------------------------
# Metadata store
# --------------------------------------------------------------------------------------

class SqlMetadataStore:
    """
    Reads rules from and writes logs to the sql_data_quality Fabric SQL database,
    using the notebook user's (or the pipeline's) Entra ID token.

    server   : e.g. "abc123.database.fabric.microsoft.com" (from the database's
               Settings > Connection strings), without "tcp:" or ",1433".
    database : the full database name shown in the connection string,
               e.g. "sql_data_quality-<guid>".
    """

    _SQL_COPT_SS_ACCESS_TOKEN = 1256

    def __init__(self, server: str, database: str, driver: str = "ODBC Driver 18 for SQL Server"):
        self.server = server
        self.database = database
        self.driver = driver
        self._conn = None

    def _connect(self):
        if self._conn is not None:
            return self._conn
        import pyodbc  # available in the Fabric Spark runtime

        try:
            import notebookutils  # Fabric
            token = notebookutils.credentials.getToken("https://database.windows.net/")
        except ImportError:  # older runtimes
            from notebookutils import mssparkutils
            token = mssparkutils.credentials.getToken("https://database.windows.net/")

        token_bytes = token.encode("utf-16-le")
        token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
        conn_str = (
            f"Driver={{{self.driver}}};Server=tcp:{self.server},1433;Database={self.database};"
            "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30"
        )
        self._conn = pyodbc.connect(
            conn_str, attrs_before={self._SQL_COPT_SS_ACCESS_TOKEN: token_struct}, autocommit=True
        )
        return self._conn

    def _exec(self, sql: str, params: tuple = ()) -> list[dict]:
        cur = self._connect().cursor()
        try:
            cur.execute(sql, params)
            # Skip to the first result set, if there is one.
            while cur.description is None:
                if not cur.nextset():
                    return []
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            cur.close()

    def get_entity(self, workspace_name, lakehouse_name, schema_name, table_name) -> Optional[dict]:
        rows = self._exec(
            "EXEC dq.sp_GetEntity @WorkspaceName=?, @LakehouseName=?, @SchemaName=?, @TableName=?",
            (workspace_name, lakehouse_name, schema_name, table_name),
        )
        return rows[0] if rows else None

    def get_active_rules(self, entity_id: int) -> list[dict]:
        return self._exec("EXEC dq.sp_GetActiveRules @EntityId=?", (entity_id,))

    def start_run(self, entity_id: int, pipeline_run_id: Optional[str], rows_read: int) -> int:
        rows = self._exec(
            "EXEC dq.sp_StartRun @EntityId=?, @PipelineRunId=?, @RowsRead=?",
            (entity_id, pipeline_run_id, rows_read),
        )
        return int(rows[0]["RunId"])

    def log_rule_result(self, run_id: int, rule_id: int, status: str, rows_checked=None,
                        rows_failed=None, observed_value=None, message=None, sample_keys=None) -> None:
        self._exec(
            "EXEC dq.sp_LogRuleResult @RunId=?, @RuleId=?, @Status=?, @RowsChecked=?, @RowsFailed=?, "
            "@ObservedValue=?, @Message=?, @SampleKeys=?",
            (run_id, rule_id, status, rows_checked, rows_failed,
             None if observed_value is None else str(observed_value)[:400], message, sample_keys),
        )

    def end_run(self, run_id: int, status: str, rows_passed=None, rows_quarantined=None,
                error_message=None) -> None:
        self._exec(
            "EXEC dq.sp_EndRun @RunId=?, @Status=?, @RowsPassed=?, @RowsQuarantined=?, @ErrorMessage=?",
            (run_id, status, rows_passed, rows_quarantined, error_message),
        )


# --------------------------------------------------------------------------------------
# Results
# --------------------------------------------------------------------------------------

@dataclass
class RuleOutcome:
    rule_id: int
    rule_name: str
    rule_type: str
    action: str
    status: str                      # Passed, Failed, Error
    rows_checked: Optional[int] = None
    rows_failed: Optional[int] = None
    observed_value: Any = None
    message: Optional[str] = None
    sample_keys: Optional[str] = None


@dataclass
class QualityResult:
    run_id: int
    status: str                      # Succeeded, Warning
    clean_df: DataFrame
    rows_read: int
    rows_passed: int
    rows_quarantined: int
    quarantine_table: Optional[str]  # where quarantined rows were written, if any
    outcomes: list[RuleOutcome] = field(default_factory=list)

    def summary(self) -> str:
        lines = [f"DQ run {self.run_id}: {self.status}. Read {self.rows_read}, passed {self.rows_passed}, "
                 f"quarantined {self.rows_quarantined}."]
        for o in self.outcomes:
            failed = "" if o.rows_failed is None else f", failed rows {o.rows_failed}"
            lines.append(f"  [{o.status}] {o.rule_name} ({o.rule_type}, {o.action}{failed})"
                         + (f": {o.message}" if o.message and o.status != "Passed" else ""))
        return "\n".join(lines)


# --------------------------------------------------------------------------------------
# Rule evaluation
# --------------------------------------------------------------------------------------

def _split_columns(columns: Optional[str]) -> list[str]:
    return [c.strip() for c in (columns or "").split(",") if c.strip()]


def _params(rule: dict) -> dict:
    raw = rule.get("Parameters")
    if raw is None or raw == "":
        return {}
    return raw if isinstance(raw, dict) else json.loads(raw)


def _col(name: str) -> Column:
    return F.col(f"`{name}`")


def _require_columns(df: DataFrame, names: list[str]) -> None:
    lower = {c.lower() for c in df.columns}
    missing = [n for n in names if n.lower() not in lower]
    if missing:
        raise ValueError(f"Column(s) not found: {', '.join(missing)}")


def _row_failure_condition(df: DataFrame, rule: dict) -> Column:
    """Return a boolean Column that is True for rows that FAIL the rule."""
    rule_type = rule["RuleTypeCode"]
    cols = _split_columns(rule.get("Columns"))
    p = _params(rule)
    _require_columns(df, cols)

    if rule_type == "not_null":
        if not cols:
            raise ValueError("not_null needs Columns")
        cond = None
        for c in cols:
            cond = _col(c).isNull() if cond is None else (cond | _col(c).isNull())
        return cond

    if rule_type == "unique":
        if not cols:
            raise ValueError("unique needs Columns")
        w = Window.partitionBy(*[_col(c) for c in cols])
        return F.count(F.lit(1)).over(w) > 1

    if rule_type == "allowed_values":
        values = p.get("values")
        if len(cols) != 1 or not isinstance(values, list):
            raise ValueError('allowed_values needs one column and {"values": [...]}')
        c = _col(cols[0])
        return c.isNotNull() & ~c.isin(values)

    if rule_type == "range":
        if len(cols) != 1:
            raise ValueError("range needs one column")
        lo, hi = p.get("min"), p.get("max")
        if lo is None and hi is None:
            raise ValueError('range needs "min" and/or "max"')
        inclusive = p.get("inclusive", True)
        c = _col(cols[0])
        cond = F.lit(False)
        if lo is not None:
            cond = cond | ((c < F.lit(lo)) if inclusive else (c <= F.lit(lo)))
        if hi is not None:
            cond = cond | ((c > F.lit(hi)) if inclusive else (c >= F.lit(hi)))
        return c.isNotNull() & cond

    if rule_type == "custom_sql":
        expression = p.get("expression")
        if not expression:
            raise ValueError('custom_sql needs {"expression": "..."}')
        # A NULL result counts as a failure.
        return ~F.coalesce(F.expr(expression).cast("boolean"), F.lit(False))

    raise ValueError(f"Unknown row rule type: {rule_type}")


def _evaluate_table_rule(df: DataFrame, rule: dict, rows_read: int) -> RuleOutcome:
    rule_type = rule["RuleTypeCode"]
    p = _params(rule)
    out = RuleOutcome(rule["RuleId"], rule["RuleName"], rule_type, rule["Action"], "Passed",
                      rows_checked=rows_read)

    if rule_type == "row_count":
        lo, hi = p.get("min"), p.get("max")
        if lo is None and hi is None:
            raise ValueError('row_count needs "min" and/or "max"')
        out.observed_value = rows_read
        if (lo is not None and rows_read < lo) or (hi is not None and rows_read > hi):
            out.status = "Failed"
            out.message = f"Row count {rows_read} is outside the expected range [{lo}, {hi}]."
        return out

    if rule_type == "freshness":
        cols = _split_columns(rule.get("Columns"))
        max_age = p.get("max_age_hours")
        if len(cols) != 1 or max_age is None:
            raise ValueError('freshness needs one timestamp column and {"max_age_hours": ...}')
        _require_columns(df, cols)
        c = _col(cols[0]).cast("timestamp")
        row = df.agg(
            F.max(c).alias("newest"),
            ((F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.max(c))) / 3600.0).alias("age_h"),
        ).first()
        if row["newest"] is None:
            out.status = "Failed"
            out.message = f"No values in {cols[0]}, so freshness cannot be confirmed."
            return out
        age = float(row["age_h"])
        out.observed_value = f"{age:.2f} hours (newest {row['newest']})"
        if age > float(max_age):
            out.status = "Failed"
            out.message = f"Newest {cols[0]} is {age:.1f} hours old; the limit is {max_age} hours."
        return out

    raise ValueError(f"Unknown table rule type: {rule_type}")


def _write_quarantine(quarantined: DataFrame, target: str) -> None:
    """Append to a Delta table. target is an abfss:// path or a catalog name (lakehouse.table)."""
    writer = quarantined.write.format("delta").mode("append").option("mergeSchema", "true")
    if "://" in target:
        writer.save(target)
    else:
        writer.saveAsTable(target)


def _short_error(e: Exception) -> str:
    text = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
    return text[:1000]


def _sample_keys(failed_df: DataFrame, key_columns: list[str]) -> Optional[str]:
    if not key_columns:
        return None
    rows = failed_df.select(*[_col(k) for k in key_columns]).limit(MAX_SAMPLE_KEYS).collect()
    samples = [{k: (None if r[k] is None else str(r[k])) for k in key_columns} for r in rows]
    return json.dumps(samples)


# --------------------------------------------------------------------------------------
# Main entry point
# --------------------------------------------------------------------------------------

def run_quality_checks(
    df: DataFrame,
    store,
    workspace_name: str,
    lakehouse_name: str,
    table_name: str,
    schema_name: str = "dbo",
    pipeline_run_id: Optional[str] = None,
    quarantine_lakehouse: str = "lh_ops",
    quarantine_table: Optional[str] = None,
    quarantine_path: Optional[str] = None,
    spark: Optional[SparkSession] = None,
) -> QualityResult:
    """
    Check df against the active rules of the Silver entity and return the rows that may
    be written to Silver.

    Quarantined rows go to the Ops lakehouse, not to Silver:
    quarantine_lakehouse : Ops lakehouse in the same workspace as the notebook. Default "lh_ops".
    quarantine_table     : table name in the Ops lakehouse. Default "quarantine_<schema>_<table>".
    quarantine_path      : optional abfss:// path to the Ops lakehouse "Tables" folder, for an
                           Ops lakehouse in another workspace, e.g.
                           "abfss://<workspace>@onelake.dfs.fabric.microsoft.com/lh_ops.Lakehouse/Tables".
                           When set, quarantine_lakehouse is not used.
    Raises DataQualityStopError when a Stop rule fails or a rule cannot be evaluated.
    """
    spark = spark or SparkSession.getActiveSession()
    entity = store.get_entity(workspace_name, lakehouse_name, schema_name, table_name)
    if entity is None:
        raise DataQualityStopError(
            f"No active DQ entity for {workspace_name}/{lakehouse_name}/{schema_name}.{table_name}. "
            "Register it with dq.sp_UpsertEntity."
        )

    entity_id = int(entity["EntityId"])
    key_columns = _split_columns(entity.get("KeyColumns"))
    rules = store.get_active_rules(entity_id)
    quarantine_table = quarantine_table or f"quarantine_{schema_name}_{table_name}"
    quarantine_target = (f"{quarantine_path.rstrip('/')}/{quarantine_table}" if quarantine_path
                         else f"{quarantine_lakehouse}.{quarantine_table}")

    df = df.cache()
    rows_read = df.count()
    run_id = store.start_run(entity_id, pipeline_run_id, rows_read)
    outcomes: list[RuleOutcome] = []

    def fail(message: str):
        for o in outcomes:
            store.log_rule_result(run_id, o.rule_id, o.status, o.rows_checked, o.rows_failed,
                                  o.observed_value, o.message, o.sample_keys)
        store.end_run(run_id, "Failed", error_message=message)
        df.unpersist()
        raise DataQualityStopError(message, run_id)

    try:
        # 1. Table-level rules (row_count, freshness).
        for rule in [r for r in rules if r["Scope"] == "Table"]:
            try:
                outcomes.append(_evaluate_table_rule(df, rule, rows_read))
            except Exception as e:  # noqa: BLE001
                outcomes.append(RuleOutcome(rule["RuleId"], rule["RuleName"], rule["RuleTypeCode"],
                                            rule["Action"], "Error", message=f"Rule could not be evaluated: {_short_error(e)}"))

        # 2. Row-level rules: add one boolean "fails" column per rule, then count in one pass.
        row_rules = [r for r in rules if r["Scope"] == "Row"]
        flagged = df
        evaluated: list[dict] = []
        for rule in row_rules:
            fail_col = f"{FAIL_COL_PREFIX}{rule['RuleId']}"
            try:
                candidate = flagged.withColumn(fail_col, _row_failure_condition(df, rule))
                candidate.limit(0).collect()  # surfaces analysis errors (bad column, bad SQL) now
                flagged = candidate
                evaluated.append(rule)
            except Exception as e:  # noqa: BLE001
                outcomes.append(RuleOutcome(rule["RuleId"], rule["RuleName"], rule["RuleTypeCode"],
                                            rule["Action"], "Error", rows_checked=rows_read,
                                            message=f"Rule could not be evaluated: {_short_error(e)}"))

        if evaluated:
            flagged = flagged.cache()
            counts = flagged.agg(*[
                F.sum(F.col(f"{FAIL_COL_PREFIX}{r['RuleId']}").cast("long")).alias(str(r["RuleId"]))
                for r in evaluated
            ]).first().asDict()
        else:
            counts = {}

        for rule in evaluated:
            n_failed = int(counts.get(str(rule["RuleId"])) or 0)
            o = RuleOutcome(rule["RuleId"], rule["RuleName"], rule["RuleTypeCode"], rule["Action"],
                            "Failed" if n_failed else "Passed", rows_checked=rows_read, rows_failed=n_failed)
            if n_failed:
                o.message = f"{n_failed} of {rows_read} rows failed."
                if rule["Action"] == "Warn":
                    o.sample_keys = _sample_keys(
                        flagged.filter(F.col(f"{FAIL_COL_PREFIX}{rule['RuleId']}")), key_columns)
            outcomes.append(o)

        # 3. Stop if any Stop rule failed or any rule could not be evaluated.
        errors = [o for o in outcomes if o.status == "Error"]
        stops = [o for o in outcomes if o.status == "Failed" and o.action == "Stop"]
        if errors or stops:
            names = ", ".join(o.rule_name for o in errors + stops)
            reason = "Rule(s) could not be evaluated" if errors and not stops else "Stop rule(s) failed"
            if flagged is not df:
                flagged.unpersist()
            fail(f"{reason}: {names}.")

        # 4. Split quarantined and clean rows.
        q_rules = [r for r in evaluated if r["Action"] == "Quarantine"
                   and int(counts.get(str(r["RuleId"])) or 0) > 0]
        helper_cols = [f"{FAIL_COL_PREFIX}{r['RuleId']}" for r in evaluated]
        rows_quarantined = 0
        if q_rules:
            any_q = None
            failed_ids = []
            failed_names = []
            for r in q_rules:
                c = F.col(f"{FAIL_COL_PREFIX}{r['RuleId']}")
                any_q = c if any_q is None else (any_q | c)
                failed_ids.append(F.when(c, F.lit(int(r["RuleId"]))))
                failed_names.append(F.when(c, F.lit(r["RuleName"])))

            quarantined = (
                flagged.filter(any_q)
                .withColumn("_dq_run_id", F.lit(run_id).cast("long"))
                .withColumn("_dq_failed_rule_ids", F.filter(F.array(*failed_ids), lambda x: x.isNotNull()))
                .withColumn("_dq_failed_rules", F.filter(F.array(*failed_names), lambda x: x.isNotNull()))
                .withColumn("_dq_quarantined_at", F.current_timestamp())
                .drop(*helper_cols)
            )
            rows_quarantined = quarantined.count()
            _write_quarantine(quarantined, quarantine_target)
            clean_df = flagged.filter(~any_q).drop(*helper_cols)
        else:
            clean_df = flagged.drop(*helper_cols) if helper_cols else df

        rows_passed = rows_read - rows_quarantined

        # 5. Log and close the run.
        for o in outcomes:
            store.log_rule_result(run_id, o.rule_id, o.status, o.rows_checked, o.rows_failed,
                                  o.observed_value, o.message, o.sample_keys)
        status = "Warning" if any(o.status == "Failed" for o in outcomes) else "Succeeded"
        store.end_run(run_id, status, rows_passed=rows_passed, rows_quarantined=rows_quarantined)

        return QualityResult(run_id, status, clean_df, rows_read, rows_passed, rows_quarantined,
                             quarantine_target if q_rules else None, outcomes)

    except DataQualityStopError:
        raise
    except Exception as e:  # unexpected engine failure: close the run, then re-raise
        try:
            store.end_run(run_id, "Failed", error_message=f"Engine error: {_short_error(e)}")
        finally:
            df.unpersist()
        raise
