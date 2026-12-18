"""
Plants known data quality issues in AdventureWorksLT DataFrames, so every rule action
(Stop, Quarantine, Warn) shows up in the end-to-end test. Rows are picked by lowest key,
so the result is the same on every run.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _lowest_keys(df: DataFrame, key: str, n: int) -> list:
    return [r[0] for r in df.select(key).orderBy(key).limit(n).collect()]


def _set(df: DataFrame, key: str, key_value, column: str, value: F.Column) -> DataFrame:
    dtype = dict(df.dtypes)[column]
    return df.withColumn(column, F.when(F.col(key) == key_value, value.cast(dtype)).otherwise(F.col(column)))


def plant_customer(df: DataFrame) -> DataFrame:
    k = _lowest_keys(df, "CustomerID", 11)
    df = _set(df, "CustomerID", k[0], "EmailAddress", F.lit(None))              # not_null    -> Quarantine
    df = _set(df, "CustomerID", k[1], "EmailAddress", F.lit(None))              # not_null    -> Quarantine
    df = _set(df, "CustomerID", k[2], "EmailAddress", F.lit("invalid-email"))   # custom_sql  -> Quarantine
    df = _set(df, "CustomerID", k[3], "Title", F.lit("Xx."))                    # allowed     -> Warn
    return df.unionByName(df.filter(F.col("CustomerID") == k[10]))             # duplicate   -> Quarantine (2 rows)


def plant_product(df: DataFrame) -> DataFrame:
    k = _lowest_keys(df, "ProductID", 2)
    df = _set(df, "ProductID", k[0], "ListPrice", F.lit(-10))                   # range       -> Quarantine
    df = _set(df, "ProductID", k[1], "SellEndDate",
              F.col("SellStartDate") - F.expr("INTERVAL 30 DAYS"))              # custom_sql  -> Warn
    return df


def plant_salesorderheader(df: DataFrame) -> DataFrame:
    k = _lowest_keys(df, "SalesOrderID", 1)
    return _set(df, "SalesOrderID", k[0], "Status", F.lit(9))                  # allowed     -> Stop


def plant_salesorderdetail(df: DataFrame) -> DataFrame:
    k = _lowest_keys(df, "SalesOrderDetailID", 3)
    df = _set(df, "SalesOrderDetailID", k[0], "OrderQty", F.lit(0))            # range       -> Quarantine
    df = _set(df, "SalesOrderDetailID", k[1], "UnitPriceDiscount", F.lit(1.5)) # range       -> Warn
    return df.unionByName(df.filter(F.col("SalesOrderDetailID") == k[2]))     # duplicate   -> Quarantine (2 rows)


PLANTERS = {
    "saleslt_customer": plant_customer,
    "saleslt_product": plant_product,
    "saleslt_salesorderheader": plant_salesorderheader,
    "saleslt_salesorderdetail": plant_salesorderdetail,
}

# Source table in the AdventureWorksLT sample, and columns left out of Bronze.
SOURCES = {
    "saleslt_customer": ("SalesLT.Customer", ["PasswordHash", "PasswordSalt"]),
    "saleslt_product": ("SalesLT.Product", ["ThumbNailPhoto"]),
    "saleslt_salesorderheader": ("SalesLT.SalesOrderHeader", []),
    "saleslt_salesorderdetail": ("SalesLT.SalesOrderDetail", []),
}
